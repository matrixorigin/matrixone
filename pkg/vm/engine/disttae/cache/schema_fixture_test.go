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

package cache

import (
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/stretchr/testify/require"
)

func columnUpdateFixture(t testing.TB, count int) (*CatalogCache, *TableItem, Columns) {
	t.Helper()
	cols := make(Columns, count+1)
	typ := types.T_uint64.ToType()
	encoded, err := typ.Marshal()
	require.NoError(t, err)
	for i := range count {
		cols[i] = catalog.Column{AccountId: 7, DatabaseId: 8, TableId: 9, DatabaseName: "db", TableName: "t",
			Name: fmt.Sprintf("c%d", i), Num: int32(i + 1), Seqnum: uint16(i), Typ: encoded,
			ConstraintType: catalog.SystemColNoConstraint}
	}
	cols[0].ConstraintType = catalog.SystemColPKConstraint
	cols[0].HasDef = 1
	cols[0].DefaultExpr, err = (&plan.Default{OriginString: "7"}).Marshal()
	require.NoError(t, err)
	if count > 1 {
		cols[1].IsClusterBy = 1
		cols[1].HasUpdate = 1
		cols[1].UpdateExpr, err = (&plan.OnUpdate{OriginString: "c0 + 1"}).Marshal()
		require.NoError(t, err)
	}
	if count > 2 {
		cols[2].HasGenerated = 1
		cols[2].GeneratedExpr, err = (&plan.GeneratedCol{OriginString: "c0 + c1"}).Marshal()
		require.NoError(t, err)
	}
	rowType := types.T_Rowid.ToType()
	rowEncoded, err := rowType.Marshal()
	require.NoError(t, err)
	cols[count] = catalog.Column{AccountId: 7, DatabaseId: 8, TableId: 9, DatabaseName: "db", TableName: "t",
		Name: catalog.Row_ID, Num: int32(count + 1), Seqnum: uint16(count), Typ: rowEncoded, IsHidden: 1}
	item := &TableItem{AccountId: 7, DatabaseId: 8, Id: 9, Name: "t", Ts: timestamp.Timestamp{PhysicalTime: 100},
		PrimaryIdx: -1, PrimarySeqnum: -1, ClusterByIdx: -1}
	InitTableItemWithColumns(item, cols)
	cc := NewCatalog()
	cc.setTableItem(item, true)
	return cc, item, cols
}

func columnUpdateBatch(t testing.TB, cols Columns, at int64) *batch.Batch {
	t.Helper()
	mp := mpool.MustNewZero()
	packer := types.NewPacker()
	defer packer.Close()
	data, err := catalog.GenCreateColumnTuples(cols, mp, packer)
	require.NoError(t, err)
	bat := batch.NewWithSize(len(data.Vecs) + MO_OFF)
	copy(bat.Vecs[MO_OFF:], data.Vecs)
	bat.Vecs[MO_ROWID_IDX] = vector.NewVec(types.T_Rowid.ToType())
	bat.Vecs[MO_TIMESTAMP_IDX] = vector.NewVec(types.T_TS.ToType())
	for range cols {
		require.NoError(t, vector.AppendFixed(bat.Vecs[MO_ROWID_IDX], types.Rowid{}, false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[MO_TIMESTAMP_IDX], types.BuildTS(at, 0), false, mp))
	}
	bat.SetRowCount(len(cols))
	t.Cleanup(func() { bat.Clean(mp); require.Zero(t, mp.CurrNB()); mpool.DeleteMPool(mp) })
	return bat
}
