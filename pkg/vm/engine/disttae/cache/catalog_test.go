// Copyright 2022 Matrix Origin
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

package cache

import (
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

func TestCompositePrimaryKeyDoesNotReferenceProjectedColumn(t *testing.T) {
	constraint := &engine.ConstraintDef{Cts: []engine.Constraint{
		&engine.PrimaryKeyDef{Pkey: &plan.PrimaryKeyDef{PkeyColName: catalog.CPrimaryKeyColName}},
	}}
	wire, err := constraint.MarshalBinary()
	require.NoError(t, err)
	projection, defs := getTableDef(&TableItem{Constraint: wire}, buildCanonicalDefs(&TableItem{Constraint: wire}, []engine.TableDef{
		&engine.AttributeDef{Attr: engine.Attribute{Name: catalog.CPrimaryKeyColName}},
	}))
	require.NotNil(t, projection.Pkey.CompPkeyCol)
	for _, def := range defs {
		if c, ok := def.(*engine.ConstraintDef); ok {
			pk := c.Cts[0].(*engine.PrimaryKeyDef).Pkey
			require.Nil(t, pk.CompPkeyCol)
			projection.Pkey.PkeyColName = "changed"
			require.Equal(t, catalog.CPrimaryKeyColName, pk.PkeyColName)
			return
		}
	}
	t.Fatal("missing engine constraint")
}

func TestReadPlanTableDefOwnsProjection(t *testing.T) {
	item := &TableItem{Name: "t", Defs: []engine.TableDef{&engine.AttributeDef{Attr: engine.Attribute{Name: "a", Default: &plan.Default{OriginString: "original"}}}}}
	first, second := item.ReadPlanTableDef(), item.ReadPlanTableDef()
	require.NotNil(t, first)
	require.NotNil(t, second)
	first.Cols[0].Default.OriginString = "changed"
	require.Equal(t, "original", second.Cols[0].Default.OriginString)
	require.Equal(t, "original", item.Defs[0].(*engine.AttributeDef).Attr.Default.OriginString)
	require.Nil(t, (&TableItem{}).ReadPlanTableDef())
}

func TestReadPlanTableDefComplexConstraintIsolation(t *testing.T) {
	idx := &plan.IndexDef{IndexName: "idx", Parts: []string{"a", "b"}, Unique: true}
	fk := &plan.ForeignKeyDef{Name: "fk", Cols: []uint64{1}, ForeignTbl: 42, ForeignCols: []uint64{2}}
	pk := &plan.PrimaryKeyDef{PkeyColName: catalog.CPrimaryKeyColName, Names: []string{"a", "b"}}
	check := &plan.CheckDef{Name: "positive", OriginSql: "a > 0"}
	item := &TableItem{Id: 11, DatabaseId: 12, Name: "t", DatabaseName: "db", Version: 7,
		ExtraInfo: &api.SchemaExtra{Checks: []*plan.CheckDef{check}, DefaultCharset: 2},
		Defs: []engine.TableDef{
			&engine.AttributeDef{Attr: engine.Attribute{Name: "a"}},
			&engine.AttributeDef{Attr: engine.Attribute{Name: "b"}},
			&engine.AttributeDef{Attr: engine.Attribute{Name: catalog.CPrimaryKeyColName}},
			&engine.ConstraintDef{Cts: []engine.Constraint{&engine.PrimaryKeyDef{Pkey: pk}, &engine.IndexDef{Indexes: []*plan.IndexDef{idx}}, &engine.ForeignKeyDef{Fkeys: []*plan.ForeignKeyDef{fk}}}},
		},
	}
	first, second := item.ReadPlanTableDef(), item.ReadPlanTableDef()
	require.Equal(t, uint32(7), first.Version)
	require.Equal(t, uint64(11), first.TblId)
	require.Equal(t, uint64(12), first.DbId)
	require.Equal(t, []string{"a", "b"}, first.Pkey.Names)
	require.NotNil(t, first.Pkey.CompPkeyCol)
	require.Equal(t, []string{"a", "b"}, first.Indexes[0].Parts)
	require.Equal(t, uint64(42), first.Fkeys[0].ForeignTbl)
	require.Equal(t, "a > 0", first.Checks[0].OriginSql)
	first.Pkey.Names[0] = "changed"
	first.Pkey.CompPkeyCol.Name = "changed"
	first.Indexes[0].Parts[0] = "changed"
	first.Fkeys[0].ForeignCols[0] = 99
	first.Checks[0].OriginSql = "changed"
	require.Equal(t, "a", second.Pkey.Names[0])
	require.Equal(t, catalog.CPrimaryKeyColName, second.Pkey.CompPkeyCol.Name)
	require.Equal(t, "a", second.Indexes[0].Parts[0])
	require.Equal(t, uint64(2), second.Fkeys[0].ForeignCols[0])
	require.Equal(t, "a > 0", second.Checks[0].OriginSql)
	require.Equal(t, "a", pk.Names[0])
	require.Nil(t, pk.CompPkeyCol)
	require.Equal(t, "a", idx.Parts[0])
	require.Equal(t, uint64(2), fk.ForeignCols[0])
	require.Equal(t, "a > 0", check.OriginSql)
}

func TestProjectColumnsOwnsExpressions(t *testing.T) {
	attr := &engine.AttributeDef{Attr: engine.Attribute{Name: "A", Default: &plan.Default{OriginString: "default"}, OnUpdate: &plan.OnUpdate{OriginString: "update"}, GeneratedCol: &plan.GeneratedCol{OriginString: "generated"}}}
	defs := []engine.TableDef{attr}
	first, names, _ := projectColumns("t", defs)
	second, _, _ := projectColumns("t", defs)
	require.Equal(t, int32(0), names["a"])
	first[0].Default.OriginString = "changed"
	first[0].OnUpdate.OriginString = "changed"
	first[0].GeneratedCol.OriginString = "changed"
	require.Equal(t, "default", attr.Attr.Default.OriginString)
	require.Equal(t, "update", attr.Attr.OnUpdate.OriginString)
	require.Equal(t, "generated", attr.Attr.GeneratedCol.OriginString)
	require.Equal(t, "default", second[0].Default.OriginString)
	require.Equal(t, "update", second[0].OnUpdate.OriginString)
	require.Equal(t, "generated", second[0].GeneratedCol.OriginString)
}

func TestCopyTableItemPreservesProjectionMetadata(t *testing.T) {
	src := &TableItem{Id: 3, DatabaseName: "db", CatalogVersion: 7, LogicalId: 9}
	dst := &TableItem{}
	copyTableItem(dst, src)
	require.Equal(t, src.Id, dst.Id)
	require.Equal(t, src.DatabaseName, dst.DatabaseName)
	require.Equal(t, src.CatalogVersion, dst.CatalogVersion)
	require.Equal(t, src.LogicalId, dst.LogicalId)
}

const (
	Rows = 10
)

func TestGetTableDefRestoresChecksFromSchemaExtra(t *testing.T) {
	check := &plan.CheckDef{Name: "t_chk_1", Check: &plan.Expr{}}
	enum := &plan.EnumUnsupportedDefault{Charset: "legacy"}
	tableDef, _ := getTableDef(&TableItem{
		Name:      "t",
		ExtraInfo: &api.SchemaExtra{Checks: []*plan.CheckDef{check}, EnumUnsupportedDefault: enum},
	}, nil)
	require.Equal(t, []*plan.CheckDef{check}, tableDef.Checks)
	check.Name, enum.Charset = "changed", "changed"
	require.Equal(t, "t_chk_1", tableDef.Checks[0].Name)
	require.Equal(t, "legacy", tableDef.EnumUnsupportedDefault.Charset)
	require.True(t, tableDef.CheckEnforced(check.Name))
	disabledCheck := &plan.CheckDef{Name: "t_chk_1", Check: &plan.Expr{}}
	disabled, _ := getTableDef(&TableItem{Name: "t", ExtraInfo: &api.SchemaExtra{Checks: []*plan.CheckDef{disabledCheck}, NotEnforcedChecks: []string{disabledCheck.Name}}}, nil)
	require.Equal(t, tableDef.Checks, disabled.Checks)
	require.Empty(t, disabled.EnforcedChecks())
}

func TestGetTableDefKeepsTemporarySessionStateContextual(t *testing.T) {
	tableDef, _ := getTableDef(&TableItem{Kind: catalog.SystemTemporaryTable}, nil)
	require.NotNil(t, tableDef)
	require.Equal(t, catalog.SystemTemporaryTable, tableDef.TableType)
	require.False(t, tableDef.IsTemporary)
}

func TestCatalogCacheConcurrentGC(t *testing.T) {
	cc := NewCatalog()

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(ts int64) {
			defer wg.Done()
			cc.GC(timestamp.Timestamp{PhysicalTime: ts})
		}(int64(i + 1))
	}
	wg.Wait()
}

func TestCatalogGCVersionRetirementPreservesVisibility(t *testing.T) {
	t.Run("real GC keeps tombstones authoritative during retirement", func(t *testing.T) {
		cc := NewCatalog()
		cc.UpdateDuration(types.TS{}, types.MaxTs())
		cc.databases.data.Set(&DatabaseItem{
			AccountId: 1, Name: "dropped_db", Id: 41,
			Ts: timestamp.Timestamp{PhysicalTime: 10},
		})
		cc.databases.data.Set(&DatabaseItem{
			AccountId: 1, Name: "dropped_db", Id: 41, deleted: true,
			Ts: timestamp.Timestamp{PhysicalTime: 20},
		})
		cc.tables.data.Set(&TableItem{
			AccountId: 1, DatabaseId: 2, Name: "dropped_table", Id: 41,
			Ts: timestamp.Timestamp{PhysicalTime: 10},
		})
		cc.tables.data.Set(&TableItem{
			AccountId: 1, DatabaseId: 2, Name: "dropped_table", Id: 41, deleted: true,
			Ts: timestamp.Timestamp{PhysicalTime: 20},
		})

		deleteCounts := make(map[catalogGCDeleteKind]int)
		cc.gcDeleteObserverForTesting = func(kind catalogGCDeleteKind) {
			deleteCounts[kind]++
			require.False(t, cc.CanServe(types.BuildTS(15, 0)),
				"snapshots whose history is being retired must fall back to storage")
			switch kind {
			case catalogGCDeleteDatabase:
				query := &DatabaseItem{
					AccountId: 1, Name: "dropped_db",
					Ts: timestamp.Timestamp{PhysicalTime: 40},
				}
				require.False(t, cc.GetDatabase(query),
					"catalog GC must never expose a superseded live database version")
			case catalogGCDeleteTable:
				query := &TableItem{
					AccountId: 1, DatabaseId: 2, Name: "dropped_table",
					Ts: timestamp.Timestamp{PhysicalTime: 40},
				}
				require.False(t, cc.GetTable(query),
					"catalog GC must never expose a superseded live table version")
			}
		}

		cc.GC(timestamp.Timestamp{PhysicalTime: 30})
		require.Equal(t, 2, deleteCounts[catalogGCDeleteDatabase])
		require.Equal(t, 2, deleteCounts[catalogGCDeleteTable])
	})

	t.Run("GC retains newest live recreation", func(t *testing.T) {
		cc := NewCatalog()
		cc.UpdateDuration(types.TS{}, types.MaxTs())
		cc.databases.data.Set(&DatabaseItem{
			AccountId: 1, Name: "recreated_db", Id: 41,
			Ts: timestamp.Timestamp{PhysicalTime: 10},
		})
		cc.databases.data.Set(&DatabaseItem{
			AccountId: 1, Name: "recreated_db", Id: 41, deleted: true,
			Ts: timestamp.Timestamp{PhysicalTime: 20},
		})
		cc.databases.data.Set(&DatabaseItem{
			AccountId: 1, Name: "recreated_db", Id: 42,
			Ts: timestamp.Timestamp{PhysicalTime: 20},
		})

		cc.GC(timestamp.Timestamp{PhysicalTime: 30})
		query := &DatabaseItem{
			AccountId: 1, Name: "recreated_db",
			Ts: timestamp.Timestamp{PhysicalTime: 40},
		}
		require.True(t, cc.GetDatabase(query))
		require.Equal(t, uint64(42), query.Id)
	})

	t.Run("GC isolates identical names by account", func(t *testing.T) {
		cc := NewCatalog()
		cc.UpdateDuration(types.TS{}, types.MaxTs())
		for _, accountID := range []uint32{1, 2} {
			cc.databases.data.Set(&DatabaseItem{
				AccountId: accountID, Name: "shared_name", Id: uint64(40 + accountID),
				Ts: timestamp.Timestamp{PhysicalTime: 10},
			})
			cc.tables.data.Set(&TableItem{
				AccountId: accountID, DatabaseId: 7, Name: "shared_name", Id: uint64(40 + accountID),
				Ts: timestamp.Timestamp{PhysicalTime: 10},
			})
		}

		cc.GC(timestamp.Timestamp{PhysicalTime: 30})
		for _, accountID := range []uint32{1, 2} {
			dbQuery := &DatabaseItem{
				AccountId: accountID, Name: "shared_name",
				Ts: timestamp.Timestamp{PhysicalTime: 40},
			}
			require.True(t, cc.GetDatabase(dbQuery), "database for account %d was retired", accountID)
			tableQuery := &TableItem{
				AccountId: accountID, DatabaseId: 7, Name: "shared_name",
				Ts: timestamp.Timestamp{PhysicalTime: 40},
			}
			require.True(t, cc.GetTable(tableQuery), "table for account %d was retired", accountID)
		}
	})
}

func TestCrossDBGet(t *testing.T) {
	cc := NewCatalog()
	cc.tables.data.Set(&TableItem{
		AccountId:  1,
		DatabaseId: 272885,
		Name:       "customer",
		Ts:         timestamp.Timestamp{PhysicalTime: 100},
	})
	cc.tables.data.Set(&TableItem{
		AccountId:  1,
		DatabaseId: 272885,
		Name:       "date",
		Ts:         timestamp.Timestamp{PhysicalTime: 110},
	})
	cc.tables.data.Set(&TableItem{
		AccountId:  1,
		DatabaseId: 272885,
		Name:       "lineorder",
		Ts:         timestamp.Timestamp{PhysicalTime: 120},
	})
	require.False(t, cc.GetTable(&TableItem{
		AccountId:  1,
		DatabaseId: 272817,
		Name:       "customer",
		Ts:         timestamp.Timestamp{PhysicalTime: 200},
	}))
	require.True(t, cc.GetTable(&TableItem{
		AccountId:  1,
		DatabaseId: 272885,
		Name:       "customer",
		Ts:         timestamp.Timestamp{PhysicalTime: 200},
	}))
}

func TestCrossAccGet(t *testing.T) {
	cc := NewCatalog()
	cc.databases.data.Set(&DatabaseItem{
		AccountId: 1,
		Name:      "ssb_1g",
		Ts:        timestamp.Timestamp{PhysicalTime: 100},
	})
	cc.databases.data.Set(&DatabaseItem{
		AccountId: 1,
		Name:      "tpch_1g",
		Ts:        timestamp.Timestamp{PhysicalTime: 110},
	})
	require.False(t, cc.GetDatabase(&DatabaseItem{
		AccountId: 0,
		Name:      "ssb_1g",
		Ts:        timestamp.Timestamp{PhysicalTime: 200},
	}))
	require.True(t, cc.GetDatabase(&DatabaseItem{
		AccountId: 1,
		Name:      "ssb_1g",
		Ts:        timestamp.Timestamp{PhysicalTime: 200},
	}))
}

func TestHasNewerVersion(t *testing.T) {
	cc := NewCatalog()
	cc.tables.data.Set(&TableItem{
		AccountId:  1,
		DatabaseId: 2,
		Name:       "t",
		Id:         3,
		Version:    2,
		Owner:      19,
		Ts:         timestamp.Timestamp{PhysicalTime: 200},
	})

	require.True(t, cc.HasNewerVersion(&TableChangeQuery{
		AccountId: 1, DatabaseId: 2, Name: "t", TableId: 3, Version: 1,
		Ts: timestamp.Timestamp{PhysicalTime: 100},
	}))
	require.False(t, cc.HasNewerVersion(&TableChangeQuery{
		AccountId: 1, DatabaseId: 2, Name: "t", TableId: 3, Version: 2,
		Ts: timestamp.Timestamp{PhysicalTime: 100},
	}))
	require.False(t, cc.HasNewerVersion(&TableChangeQuery{
		AccountId: 1, DatabaseId: 2, Name: "t", TableId: 3, Version: 1,
		Ts: timestamp.Timestamp{PhysicalTime: 300},
	}))
	// An owner-only change invalidates the relation even when its schema is unchanged.
	owner := uint32(0)
	q := &TableChangeQuery{AccountId: 1, DatabaseId: 2, Name: "t", TableId: 3,
		Version: 2, Ts: timestamp.Timestamp{PhysicalTime: 100}, Owner: &owner}
	require.True(t, cc.HasNewerVersion(q))
	owner = 19
	require.False(t, cc.HasNewerVersion(q))
}

func TestHasNewerVersionDetectsDatabaseRecreation(t *testing.T) {
	cc := NewCatalog()
	cc.databases.data.Set(&DatabaseItem{
		AccountId: 1, Name: "db", Id: 20, Ts: timestamp.Timestamp{PhysicalTime: 200},
	})
	require.True(t, cc.HasNewerVersion(&TableChangeQuery{
		AccountId: 1, DatabaseId: 10, DatabaseName: "db", Name: "missing",
		Ts: timestamp.Timestamp{PhysicalTime: 100},
	}))
	require.False(t, cc.HasNewerVersion(&TableChangeQuery{
		AccountId: 1, DatabaseId: 20, DatabaseName: "db", Name: "missing",
		Ts: timestamp.Timestamp{PhysicalTime: 300},
	}))
}

func TestHasNewerVersionDetectsAnyTableChange(t *testing.T) {
	cc := NewCatalog()
	cc.setTableItem(&TableItem{
		AccountId: 1, DatabaseId: 10, Name: "new_child", Id: 20,
		Ts: timestamp.Timestamp{PhysicalTime: 200},
	}, true)
	require.False(t, cc.HasNewerVersion(&TableChangeQuery{
		AccountId: 1, DatabaseId: 10, Name: "", Ts: timestamp.Timestamp{PhysicalTime: 100},
	}))
	require.False(t, cc.HasNewerVersion(&TableChangeQuery{
		AccountId: 1, DatabaseId: 10, Name: "", Ts: timestamp.Timestamp{PhysicalTime: 300},
	}))
	require.True(t, cc.HasNewerVersion(&TableChangeQuery{
		AccountId: 1, DatabaseId: 0, Name: "", Ts: timestamp.Timestamp{PhysicalTime: 100},
	}))
	require.False(t, cc.HasNewerVersion(&TableChangeQuery{
		AccountId: 2, DatabaseId: 0, Name: "", Ts: timestamp.Timestamp{PhysicalTime: 100},
	}))

	// Account-level dependencies use the high-watermark rather than walking
	// retained table versions. A direct BTree insertion intentionally bypasses
	// the production update path and therefore must not affect the result.
	cc.tables.data.Set(&TableItem{
		AccountId: 2, DatabaseId: 20, Name: "retained", Id: 30,
		Ts: timestamp.Timestamp{PhysicalTime: 500},
	})
	require.False(t, cc.HasNewerVersion(&TableChangeQuery{
		AccountId: 2, DatabaseId: 0, Name: "", Ts: timestamp.Timestamp{PhysicalTime: 100},
	}))

	// Deletes advance the same account high-watermark.
	cc.setTableItem(&TableItem{
		AccountId: 1, DatabaseId: 10, Name: "new_child", Id: 20, deleted: true,
		Ts: timestamp.Timestamp{PhysicalTime: 400},
	}, false)
	require.True(t, cc.HasNewerVersion(&TableChangeQuery{
		AccountId: 1, DatabaseId: 0, Name: "", Ts: timestamp.Timestamp{PhysicalTime: 300},
	}))
}

func TestAccountTableChangeHighWatermarkConcurrent(t *testing.T) {
	cc := NewCatalog()
	var wg sync.WaitGroup
	for i := 1; i <= 64; i++ {
		wg.Add(1)
		go func(physicalTime int64) {
			defer wg.Done()
			cc.setTableItem(&TableItem{
				AccountId: 1, DatabaseId: uint64(physicalTime), Name: "t",
				Ts: timestamp.Timestamp{PhysicalTime: physicalTime},
			}, true)
		}(int64(i))
	}
	wg.Wait()

	require.True(t, cc.HasNewerVersion(&TableChangeQuery{
		AccountId: 1, DatabaseId: 0, Name: "", Ts: timestamp.Timestamp{PhysicalTime: 63},
	}))
	require.False(t, cc.HasNewerVersion(&TableChangeQuery{
		AccountId: 1, DatabaseId: 0, Name: "", Ts: timestamp.Timestamp{PhysicalTime: 64},
	}))
}

func TestPreparedMetadataHighWatermark(t *testing.T) {
	mp := mpool.MustNewZero()
	bat := newTestTableBatch(mp)
	defer bat.Clean(mp)
	timestamps := vector.MustFixedColWithTypeCheck[types.TS](bat.GetVector(MO_TIMESTAMP_IDX))

	cc := NewCatalog()
	cc.UpdatePreparedMetadata(bat)

	var expected timestamp.Timestamp
	for _, ts := range timestamps {
		value := ts.ToTimestamp()
		if value.Greater(expected) {
			expected = value
		}
	}
	require.Equal(t, expected, cc.GetPreparedMetadataTS())
}

func TestAccountTableChangeHighWatermarkCollisionIsConservative(t *testing.T) {
	cc := NewCatalog()
	cc.setTableItem(&TableItem{
		AccountId: 1, DatabaseId: 10, Name: "t",
		Ts: timestamp.Timestamp{PhysicalTime: 100},
	}, true)

	// A colliding account may rebuild conservatively, but it must never miss
	// the bucket's latest table change.
	require.True(t, cc.HasNewerVersion(&TableChangeQuery{
		AccountId: 1 + tableChangeBucketCount, DatabaseId: 0,
		Ts: timestamp.Timestamp{PhysicalTime: 1},
	}))
}

func TestTables(t *testing.T) {
	mp := mpool.MustNewZero()
	cc := NewCatalog()
	bat := newTestTableBatch(mp)
	accounts := vector.MustFixedColWithTypeCheck[uint32](bat.GetVector(catalog.MO_TABLES_ACCOUNT_ID_IDX + MO_OFF))
	databaseIds := vector.MustFixedColWithTypeCheck[uint64](bat.GetVector(catalog.MO_TABLES_RELDATABASE_ID_IDX + MO_OFF))
	extraInfos := vector.MustFixedColWithTypeCheck[types.Varlena](bat.GetVector(catalog.MO_TABLES_EXTRA_INFO_IDX + MO_OFF))
	{ // reset account id
		for i := range accounts {
			accounts[i] = 1
		}
	}
	{ // reset database id
		for i := range databaseIds {
			databaseIds[i] = 12
		}
	}
	empty, _, _ := types.BuildVarlena([]byte{}, nil, nil)
	{
		for i := range extraInfos {
			extraInfos[i] = empty
		}
	}
	cc.InsertTable(bat)
	tblList, tblIdList := cc.Tables(1, 12, timestamp.Timestamp{
		PhysicalTime: 100,
	})
	require.Equal(t, 10, len(tblList))
	require.Equal(t, 10, len(tblIdList))
	bat.Clean(mp)
	require.Equal(t, int64(0), mp.CurrNB())
}

func TestDatabases(t *testing.T) {
	mp := mpool.MustNewZero()
	cc := NewCatalog()
	bat := newTestDatabaseBatch(mp)
	accounts := vector.MustFixedColWithTypeCheck[uint32](bat.GetVector(catalog.MO_DATABASE_ACCOUNT_ID_IDX + MO_OFF))
	{ // reset account id
		for i := range accounts {
			accounts[i] = 0
		}
	}
	cc.InsertDatabase(bat)
	// test get
	dbList := cc.Databases(0, timestamp.Timestamp{
		PhysicalTime: 100,
	})
	require.Equal(t, 10, len(dbList))
	bat.Clean(mp)
	require.Equal(t, int64(0), mp.CurrNB())
}

func TestDatabasesWithMultiVersion(t *testing.T) {
	mp := mpool.MustNewZero()
	cc := NewCatalog()
	bat := newTestDatabaseBatch(mp)
	names := vector.MustFixedColWithTypeCheck[types.Varlena](bat.GetVector(catalog.MO_DATABASE_DAT_NAME_IDX + MO_OFF))
	accounts := vector.MustFixedColWithTypeCheck[uint32](bat.GetVector(catalog.MO_DATABASE_ACCOUNT_ID_IDX + MO_OFF))
	{ // reset account id
		for i := range accounts {
			accounts[i] = 0
		}
	}
	{ // reset names
		name := []byte{'0'}
		for i := range names {
			names[i], _, _ = types.BuildVarlena(name, nil, nil)
		}
	}
	cc.InsertDatabase(bat)
	// test get
	dbList := cc.Databases(0, timestamp.Timestamp{
		PhysicalTime: 100,
	})
	require.Equal(t, 1, len(dbList)) // only one version can be see
	bat.Clean(mp)
	require.Equal(t, int64(0), mp.CurrNB())
}

func TestDatabaseCache(t *testing.T) {
	mp := mpool.MustNewZero()
	cc := NewCatalog()
	bat := newTestDatabaseBatch(mp)
	cc.InsertDatabase(bat)
	timestamps := vector.MustFixedColWithTypeCheck[types.TS](bat.GetVector(MO_TIMESTAMP_IDX))
	names := vector.InefficientMustStrCol(bat.GetVector(catalog.MO_DATABASE_DAT_NAME_IDX + MO_OFF))
	accounts := vector.MustFixedColWithTypeCheck[uint32](bat.GetVector(catalog.MO_DATABASE_ACCOUNT_ID_IDX + MO_OFF))
	key := new(DatabaseItem)
	// test get
	for i, account := range accounts {
		key.Name = names[i]
		key.AccountId = account
		key.Ts = timestamps[i].ToTimestamp()
		ok := cc.GetDatabase(key)
		require.Equal(t, true, ok)
	}
	{ // set the deletion time
		for i := range timestamps {
			timestamps[i] = types.BuildTS(timestamps[i].Physical()+10, timestamps[i].Logical())
		}
	}
	{
		delBat := batch.NewWithSize(3)
		delBat.Vecs[0] = bat.Vecs[0]
		delBat.Vecs[1] = bat.Vecs[1]
		delBat.Vecs[2] = bat.Vecs[catalog.MO_DATABASE_CPKEY_IDX+MO_OFF]
		cc.DeleteDatabase(delBat)
	}

	// test delete
	for i, account := range accounts {
		key.Name = names[i]
		key.AccountId = account
		key.Ts = timestamps[i].ToTimestamp()
		ok := cc.GetDatabase(key)
		require.Equal(t, false, ok)
	}
	bat.Clean(mp)
	require.Equal(t, int64(0), mp.CurrNB())
}

func TestTableInsert(t *testing.T) {
	mp := mpool.MustNewZero()
	cc := NewCatalog()
	bat := newTestTableBatch(mp)
	timestamps := vector.MustFixedColWithTypeCheck[types.TS](bat.GetVector(MO_TIMESTAMP_IDX))
	accounts := vector.MustFixedColWithTypeCheck[uint32](bat.GetVector(catalog.MO_TABLES_ACCOUNT_ID_IDX + MO_OFF))
	names := vector.InefficientMustStrCol(bat.GetVector(catalog.MO_TABLES_REL_NAME_IDX + MO_OFF))
	databaseIds := vector.MustFixedColWithTypeCheck[uint64](bat.GetVector(catalog.MO_TABLES_RELDATABASE_ID_IDX + MO_OFF))

	cstrs := vector.MustFixedColWithTypeCheck[types.Varlena](bat.GetVector(catalog.MO_TABLES_CONSTRAINT_IDX + MO_OFF))
	partitioned := vector.MustFixedColWithTypeCheck[int8](bat.GetVector(catalog.MO_TABLES_PARTITIONED_IDX + MO_OFF))
	extras := vector.MustFixedColWithTypeCheck[types.Varlena](bat.GetVector(catalog.MO_TABLES_EXTRA_INFO_IDX + MO_OFF))
	empty, _, _ := types.BuildVarlena([]byte{}, nil, nil)
	for i := range accounts {
		// avoid unmarshal error
		cstrs[i] = empty
		extras[i] = empty
		partitioned[i] = 0
	}

	colBat := newTestColumnBatch(t, bat, mp)
	cc.InsertTable(bat)
	cc.InsertColumns(colBat)

	key := new(TableItem)
	// test get
	for i, account := range accounts {
		key.Name = names[i]
		key.AccountId = account
		key.DatabaseId = databaseIds[i]
		key.Ts = timestamps[i].ToTimestamp()
		ok := cc.GetTable(key)
		require.Equal(t, true, ok)
		defs, err := key.BuildEngineDefs()
		require.NoError(t, err)
		require.Equal(t, 13, len(defs), i)
	}
	{ // set the deletion time
		for i := range timestamps {
			timestamps[i] = types.BuildTS(timestamps[i].Physical()+10, timestamps[i].Logical())
		}
	}

	{
		delBat := batch.NewWithSize(3)
		delBat.Vecs[0] = bat.Vecs[0]
		delBat.Vecs[1] = bat.Vecs[1]
		delBat.Vecs[2] = bat.Vecs[catalog.MO_TABLES_CPKEY_IDX+MO_OFF]
		cc.DeleteTable(delBat)
	}

	{ // set the query time
		for i := range timestamps {
			timestamps[i] = types.BuildTS(timestamps[i].Physical()+10, timestamps[i].Logical())
		}
	}
	// test delete
	for i, account := range accounts {
		key.Name = names[i]
		key.AccountId = account
		key.DatabaseId = databaseIds[i]
		key.Ts = timestamps[i].ToTimestamp()
		ok := cc.GetTable(key)
		require.Equal(t, false, ok)
	}
	bat.Clean(mp)
	colBat.Clean(mp)
	require.Equal(t, int64(0), mp.CurrNB())
}

func newTestTableBatch(mp *mpool.MPool) *batch.Batch {
	var typs []types.Type

	typs = append(typs, types.New(types.T_Rowid, 0, 0))
	typs = append(typs, types.New(types.T_TS, 0, 0))
	typs = append(typs, catalog.MoTablesTypes...)
	return testutil.NewBatch(typs, false, Rows, mp)
}

func newTestColumnBatch(t *testing.T, ibat *batch.Batch, mp *mpool.MPool) *batch.Batch {
	var typs []types.Type
	var vec *vector.Vector

	typs = append(typs, types.New(types.T_Rowid, 0, 0))
	typs = append(typs, types.New(types.T_TS, 0, 0))
	typs = append(typs, catalog.MoColumnsTypes...)
	timestamps := vector.MustFixedColWithTypeCheck[types.TS](ibat.GetVector(MO_TIMESTAMP_IDX))
	accounts := vector.MustFixedColWithTypeCheck[uint32](ibat.GetVector(catalog.MO_TABLES_ACCOUNT_ID_IDX + MO_OFF))
	names := vector.InefficientMustBytesCol(ibat.GetVector(catalog.MO_TABLES_REL_NAME_IDX + MO_OFF))
	ids := vector.MustFixedColWithTypeCheck[uint64](ibat.GetVector(catalog.MO_TABLES_REL_ID_IDX + MO_OFF))
	databaseIds := vector.MustFixedColWithTypeCheck[uint64](ibat.GetVector(catalog.MO_TABLES_RELDATABASE_ID_IDX + MO_OFF))
	bat := batch.NewWithSize(len(typs))
	bat.SetRowCount(Rows)
	for i := range bat.Vecs {
		bat.Vecs[i] = vector.NewVec(typs[i])
	}
	for i, account := range accounts {
		for j, typ := range typs {
			switch j {
			case MO_TIMESTAMP_IDX:
				vec = vector.NewVec(typ)
				for k := 0; k < Rows; k++ {
					err := vector.AppendFixed(vec, timestamps[i], false, mp)
					require.NoError(t, err)
				}
			case catalog.MO_COLUMNS_ACCOUNT_ID_IDX + MO_OFF:
				vec = vector.NewVec(typ)
				for k := 0; k < Rows; k++ {
					err := vector.AppendFixed(vec, account, false, mp)
					require.NoError(t, err)
				}
			case catalog.MO_COLUMNS_ATT_DATABASE_ID_IDX + MO_OFF:
				vec = vector.NewVec(typ)
				for k := 0; k < Rows; k++ {
					err := vector.AppendFixed(vec, databaseIds[i], false, mp)
					require.NoError(t, err)
				}
			case catalog.MO_COLUMNS_ATT_RELNAME_ID_IDX + MO_OFF:
				vec = vector.NewVec(typ)
				for k := 0; k < Rows; k++ {
					err := vector.AppendFixed(vec, ids[i], false, mp)
					require.NoError(t, err)
				}
			case catalog.MO_COLUMNS_ATT_RELNAME_IDX + MO_OFF:
				vec = vector.NewVec(typ)
				for k := 0; k < Rows; k++ {
					err := vector.AppendBytes(vec, names[i], false, mp)
					require.NoError(t, err)
				}
			case catalog.MO_COLUMNS_ATTTYP_IDX + MO_OFF:
				data, err := types.Encode(&typ) // reuse the type for test
				require.NoError(t, err)
				vec = vector.NewVec(typ)
				for k := 0; k < Rows; k++ {
					err := vector.AppendBytes(vec, data, false, mp)
					require.NoError(t, err)
				}
			case catalog.MO_COLUMNS_ATTHASDEF_IDX + MO_OFF:
				vec = vector.NewVec(typ)
				for k := 0; k < Rows; k++ {
					err := vector.AppendFixed(vec, int8(0), false, mp)
					require.NoError(t, err)
				}
			case catalog.MO_COLUMNS_ATT_HAS_UPDATE_IDX + MO_OFF:
				vec = vector.NewVec(typ)
				for k := 0; k < Rows; k++ {
					err := vector.AppendFixed(vec, int8(0), false, mp)
					require.NoError(t, err)
				}
			case catalog.MO_COLUMNS_ATT_HAS_GENERATED_IDX + MO_OFF:
				vec = vector.NewVec(typ)
				for k := 0; k < Rows; k++ {
					err := vector.AppendFixed(vec, int8(0), false, mp)
					require.NoError(t, err)
				}
			case catalog.MO_COLUMNS_ATT_GENERATED_IDX + MO_OFF:
				vec = vector.NewVec(typ)
				for k := 0; k < Rows; k++ {
					err := vector.AppendBytes(vec, []byte(""), false, mp)
					require.NoError(t, err)
				}
			default:
				vec = testutil.NewVector(Rows, typ, mp, false, nil)
			}
			for k := 0; k < Rows; k++ {
				err := bat.Vecs[j].UnionOne(vec, int64(k), mp)
				require.NoError(t, err)
			}
			vec.Free(mp)
		}
	}
	return bat
}

func newTestDatabaseBatch(mp *mpool.MPool) *batch.Batch {
	var typs []types.Type

	typs = append(typs, types.New(types.T_Rowid, 0, 0))
	typs = append(typs, types.New(types.T_TS, 0, 0))
	typs = append(typs, catalog.MoDatabaseTypes...)
	return testutil.NewBatch(typs, false, Rows, mp)
}

func TestProjectionStreamAndRefChildIsolation(t *testing.T) {
	stream := &plan.Property{Key: "topic", Value: "original"}
	children := &engine.RefChildTableDef{Tables: []uint64{42}}
	item := &TableItem{Name: "t", Defs: []engine.TableDef{&engine.ConstraintDef{Cts: []engine.Constraint{children, &engine.StreamConfigsDef{Configs: []*plan.Property{stream}}}}}}
	first, second := item.ReadPlanTableDef(), item.ReadPlanTableDef()
	require.Equal(t, []uint64{42}, first.RefChildTbls)
	first.RefChildTbls[0] = 99
	var property *plan.Property
	for _, def := range first.Defs {
		for _, p := range def.GetProperties().GetProperties() {
			if p.Key == "topic" {
				property = p
			}
		}
	}
	require.NotNil(t, property)
	property.Value = "changed"
	require.Equal(t, []uint64{42}, second.RefChildTbls)
	require.Equal(t, []uint64{42}, children.Tables)
	require.Equal(t, "original", stream.Value)
	var value string
	for _, def := range second.Defs {
		for _, p := range def.GetProperties().GetProperties() {
			if p.Key == "topic" {
				value = p.Value
			}
		}
	}
	require.Equal(t, "original", value)
}

func TestProjectColumnsCompactBoundaries(t *testing.T) {
	for _, n := range []int{0, 1, 2} {
		defs := []engine.TableDef{&engine.CommentDef{Comment: "ignored"}}
		for i := 0; i < n; i++ {
			defs = append(defs, &engine.AttributeDef{Attr: engine.Attribute{Name: fmt.Sprintf("c%d", i), Default: &plan.Default{OriginString: "original"}}})
		}
		first, names, _ := projectColumns("t", defs)
		second, _, _ := projectColumns("t", defs)
		require.Len(t, first, n)
		require.Len(t, names, n)
		for i := range first {
			require.Equal(t, int32(i), names[first[i].Name])
			first[i].Default.OriginString = "changed"
			require.Equal(t, "original", second[i].Default.OriginString)
		}
		third, _, _ := projectColumns("t", defs)
		for _, col := range third {
			require.Equal(t, "original", col.Default.OriginString)
		}
	}
}
