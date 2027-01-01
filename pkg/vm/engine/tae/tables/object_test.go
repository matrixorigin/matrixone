// Copyright 2021 Matrix Origin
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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	api "github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/common"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/containers"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/dbutils"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index/indexwrapper"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/txn/txnbase"
	"github.com/stretchr/testify/require"
)

func TestValidatePersistedCommitTSVectors(t *testing.T) {
	mp := mpool.MustNewZero()

	valid := containers.MakeVector(types.T_TS.ToType(), mp)
	valid.Append(types.BuildTS(1, 0), false)
	got, err := validatePersistedCommitTSVectors(
		"valid",
		[]containers.Vector{valid},
	)
	require.NoError(t, err)
	require.Same(t, valid, got)
	got.Close()
	require.Zero(t, mp.CurrNB())

	for _, test := range []struct {
		name    string
		vectors func() []containers.Vector
	}{
		{
			name: "empty",
			vectors: func() []containers.Vector {
				return nil
			},
		},
		{
			name: "nil vector",
			vectors: func() []containers.Vector {
				return []containers.Vector{nil}
			},
		},
		{
			name: "wrong type is released",
			vectors: func() []containers.Vector {
				vec := containers.MakeVector(types.T_int64.ToType(), mp)
				vec.Append(int64(1), false)
				return []containers.Vector{vec}
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			got, err := validatePersistedCommitTSVectors(
				"bad",
				test.vectors(),
			)
			require.ErrorContains(t, err, "bad commits layout")
			require.Nil(t, got)
			require.Zero(t, mp.CurrNB())
		})
	}
}

func TestGetActiveRow(t *testing.T) {
	defer testutils.AfterTest(t)()
	vec := containers.MakeVector(types.T_int8.ToType(), common.DefaultAllocator)
	defer vec.Close()
	vec.Append(int8(1), false)
	vec.Append(int8(1), false)
	idx := indexwrapper.NewMutIndex(types.T_int8.ToType())
	defer idx.Close()
	require.NoError(t, idx.BatchUpsert(vec.GetDownstreamVector(), 0))
	rows, err := idx.GetActiveRow(int8(1))
	require.NoError(t, err)
	require.Equal(t, []uint32{0, 1}, rows)
}

func TestObjectAppendLifecycle(t *testing.T) {
	c := catalog.MockCatalog(nil)
	defer c.Close()
	db, err := c.CreateDBEntry("db", "", "", nil)
	require.NoError(t, err)
	table, err := db.CreateTableEntry(catalog.MockSchema(1, 0), nil, nil)
	require.NoError(t, err)
	factory := NewDataFactory(nil, "").MakeObjectFactory()
	start, prepare := types.BuildTS(1, 0), types.BuildTS(2, 0)
	newTxn := func() *txnbase.Txn {
		txn := txnbase.MockTxnReaderWithStartTS(start)
		txn.PrepareTS, txn.CommitTS = prepare, types.BuildTS(3, 0)
		return txn
	}
	for _, tombstone := range []bool{false, true} {
		id := objectio.NewObjectid()
		stats := objectio.NewObjectStatsWithObjectID(&id, false, false, false)
		require.NoError(t, objectio.SetObjectStatsRowCnt(stats, 7))
		txn := newTxn()
		entry, err := table.CreateObject(txn, &objectio.CreateObjOpt{Stats: stats, IsTombstone: tombstone}, factory)
		require.NoError(t, err)
		require.NoError(t, entry.PrepareCommit())
		require.NoError(t, entry.ApplyCommit(txn.ID))
		persisted := entry.GetObjectData()
		current, err := table.GetObjectByID(&id, tombstone)
		require.NoError(t, err)
		require.Same(t, current, persisted.GetMeta())
		require.Nil(t, current.CreateNode.Txn)
		require.False(t, persisted.CheckFlushTaskRetry(start))
		require.Equal(t, uint64(7), persisted.GetRowsOnReplay())
		require.NotContains(t, persisted.PPString(common.PPL1, 0, "", 0), "Appends:")

		id = objectio.NewObjectid()
		stats = objectio.NewObjectStatsWithObjectID(&id, true, false, false)
		entry, err = table.CreateCommittedObject(start, &objectio.CreateObjOpt{Stats: stats, IsTombstone: tombstone}, factory)
		require.NoError(t, err)
		obj := entry.GetObjectData().(*aobject)
		require.Same(t, obj.GetMutex(), obj.appendMVCC.RWMutex)
		txn = newTxn()
		an, _ := obj.appendMVCC.AddAppendNodeLocked(txn, 0, 2)
		require.True(t, obj.CheckFlushTaskRetry(start))
		require.False(t, obj.CheckFlushTaskRetry(prepare))
		require.NoError(t, an.ApplyCommit(txn.ID))
		if tombstone {
			require.Zero(t, table.GetRows())
		} else {
			require.Equal(t, uint64(2), table.GetRows())
		}

		// An outstanding reader keeps append history alive across the upgrade.
		pinned := obj.PinNode()
		require.NoError(t, obj.TryUpgrade())
		require.True(t, obj.CheckFlushTaskRetry(start))
		pinned.Unref()
		require.False(t, obj.CheckFlushTaskRetry(start))
	}
}

func TestApplyAppendLockedPadsMissingColumnsForUpgradedSchema(t *testing.T) {
	defer testutils.AfterTest(t)()

	oldSchema := catalog.MockSchema(2, 0)
	newSchema := oldSchema.Clone()
	require.NoError(t, newSchema.ApplyAlterTable(
		api.NewAddColumnReq(0, 0, "added_flag", types.NewProtoType(types.T_int8), 2),
	))

	c := catalog.MockCatalog(nil)
	defer c.Close()

	db, err := c.CreateDBEntry("db", "", "", nil)
	require.NoError(t, err)
	table, err := db.CreateTableEntry(newSchema, nil, nil)
	require.NoError(t, err)
	noid := objectio.NewObjectid()
	stats := objectio.NewObjectStatsWithObjectID(&noid, true, false, false)
	entry, err := table.CreateCommittedObject(types.BuildTS(1, 0),
		&objectio.CreateObjOpt{Stats: stats}, NewDataFactory(nil, "").MakeObjectFactory())
	require.NoError(t, err)
	node := entry.GetObjectData().(*aobject).node.Load()
	defer node.Unref()
	mnode := node.MustMNode()

	bat := containers.BuildBatch(
		oldSchema.AllNames(),
		oldSchema.AllTypes(),
		containers.Options{Allocator: common.DefaultAllocator},
	)
	defer bat.Close()
	for _, vec := range bat.Vecs {
		vec.Append(nil, true)
	}

	from, err := mnode.ApplyAppendLocked(bat)
	require.NoError(t, err)
	require.Equal(t, 0, from)

	for _, vec := range mnode.data.Vecs {
		require.Equal(t, bat.Length(), vec.Length())
	}
	addedVec := mnode.data.GetVectorByName("added_flag")
	require.Equal(t, bat.Length(), addedVec.Length())
	require.True(t, addedVec.IsNull(0))

	pool := containers.NewVectorPool("upgrade-compat", 4, containers.WithMPool(common.DefaultAllocator))
	defer pool.Close()
	require.NotPanics(t, func() {
		win := mnode.data.CloneWindowWithPool(0, bat.Length(), pool)
		win.Close()
	})
}

func TestMemoryNodeReadsAcrossSchemaVersions(t *testing.T) {
	old := catalog.MockSchema(2, 0)
	current := old.Clone()
	require.NoError(t, current.ApplyAlterTable(api.NewAddColumnReq(0, 0, "added", types.NewProtoType(types.T_int32), 1)))

	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	defer func() {
		require.Zero(t, mp.CurrNB())
		require.Zero(t, mp.OnHeapCurrNB())
	}()
	pool := containers.NewVectorPool(t.Name(), 4, containers.WithMPool(mp))
	defer pool.Close()
	rt := &dbutils.Runtime{}
	rt.VectorPool.Transient = pool
	var out *containers.Batch
	defer func() {
		if out != nil {
			out.Close()
		}
	}()
	read := func(schema *catalog.Schema, values ...int32) {
		t.Helper()
		data := containers.NewBatchWithCapacity(len(values))
		defer data.Close()
		for i, val := range values {
			def := schema.ColDefs[i]
			vec := containers.MakeVector(def.Type, mp)
			data.AddVector(def.Name, vec)
			vec.Append(val, false)
		}
		node := memoryNode{object: &aobject{baseObject: baseObject{rt: rt}}, writeSchema: schema, data: data}
		require.NoError(t, node.getDataWindowLocked(&out, current, []int{0, 1, 2}, 0, 1, mp))
	}
	read(old, 10, 11)
	read(current, 20, 22, 21)
	require.True(t, out.Vecs[1].IsNull(0))
	require.Equal(t, int32(11), out.Vecs[2].Get(0))
	require.Equal(t, int32(22), out.Vecs[1].Get(1))
	require.Equal(t, int32(21), out.Vecs[2].Get(1))
}
