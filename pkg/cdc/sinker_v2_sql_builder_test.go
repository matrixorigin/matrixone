// Copyright 2024 Matrix Origin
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

package cdc

import (
	"context"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewCDCStatementBuilder(t *testing.T) {
	t.Run("ValidBuilder_SinglePK", func(t *testing.T) {
		tableDef := &plan.TableDef{
			Name: "test_table",
			Cols: []*plan.ColDef{
				{Name: "id", Typ: plan.Type{Id: int32(types.T_int64)}},
				{Name: "name", Typ: plan.Type{Id: int32(types.T_varchar)}},
			},
			Pkey: &plan.PrimaryKeyDef{
				Names: []string{"id"},
			},
			Name2ColIndex: map[string]int32{"id": 0, "name": 1},
		}

		builder, err := NewCDCStatementBuilder("test_db", "test_table", tableDef, 1024*1024, false)

		require.NoError(t, err)
		require.NotNil(t, builder)
		assert.Equal(t, "test_db", builder.dbName)
		assert.Equal(t, "test_table", builder.tableName)
		assert.Equal(t, 2, len(builder.insertColTypes))
		assert.Equal(t, 1, len(builder.pkColNames))
		assert.Equal(t, "id", builder.pkColNames[0])
		assert.True(t, builder.isSinglePK)
		assert.False(t, builder.isMO)
	})

	t.Run("ValidBuilder_CompositePK", func(t *testing.T) {
		tableDef := &plan.TableDef{
			Name: "test_table",
			Cols: []*plan.ColDef{
				{Name: "id1", Typ: plan.Type{Id: int32(types.T_int64)}},
				{Name: "id2", Typ: plan.Type{Id: int32(types.T_int64)}},
				{Name: "name", Typ: plan.Type{Id: int32(types.T_varchar)}},
			},
			Pkey: &plan.PrimaryKeyDef{
				Names: []string{"id1", "id2"},
			},
			Name2ColIndex: map[string]int32{"id1": 0, "id2": 1, "name": 2},
		}

		builder, err := NewCDCStatementBuilder("test_db", "test_table", tableDef, 1024*1024, true)

		require.NoError(t, err)
		require.NotNil(t, builder)
		assert.Equal(t, 3, len(builder.insertColTypes))
		assert.Equal(t, 2, len(builder.pkColNames))
		assert.Equal(t, []string{"id1", "id2"}, builder.pkColNames)
		assert.False(t, builder.isSinglePK)
		assert.True(t, builder.isMO)
	})

	t.Run("ExcludesInternalColumns", func(t *testing.T) {
		tableDef := &plan.TableDef{
			Name: "test_table",
			Cols: []*plan.ColDef{
				{Name: "id", Typ: plan.Type{Id: int32(types.T_int64)}},
				{Name: "name", Typ: plan.Type{Id: int32(types.T_varchar)}},
				{Name: catalog.Row_ID, Typ: plan.Type{Id: int32(types.T_Rowid)}}, // Internal column
			},
			Pkey: &plan.PrimaryKeyDef{
				Names: []string{"id"},
			},
			Name2ColIndex: map[string]int32{"id": 0, "name": 1, catalog.Row_ID: 2},
		}

		builder, err := NewCDCStatementBuilder("test_db", "test_table", tableDef, 1024*1024, false)

		require.NoError(t, err)
		// Should only have 2 columns (id, name), excluding __mo_rowid
		assert.Equal(t, 2, len(builder.insertColTypes))
	})

	t.Run("NilTableDef", func(t *testing.T) {
		_, err := NewCDCStatementBuilder("test_db", "test_table", nil, 1024*1024, false)

		assert.Error(t, err)
		assert.Contains(t, err.Error(), "tableDef is required")
	})
}

func TestCDCEnumOrdinals(t *testing.T) {
	mp, err := mpool.NewMPool("cdc-enum", 0, mpool.NoFixed)
	require.NoError(t, err)
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	def := &plan.TableDef{
		Cols: []*plan.ColDef{
			{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}},
			{Name: "e", Typ: plan.Type{Id: int32(types.T_enum), Enumvalues: "3#1:20:1:A", EnumEncoding: 1, EnumCollation: types.EnumCollationUTF8Bin}},
			{Name: "other", Typ: plan.Type{Id: int32(types.T_enum), Enumvalues: "2#1:q0:", EnumEncoding: 1, EnumCollation: types.EnumCollationUTF8Bin}},
		},
		Pkey: &plan.PrimaryKeyDef{Names: []string{"id"}}, Name2ColIndex: map[string]int32{"id": 0},
	}
	builder, err := NewCDCStatementBuilder("dst", "t", def, 4096, false)
	require.NoError(t, err)
	bat := batch.NewWithSize(3)
	bat.Vecs[0] = vector.NewVec(types.T_int32.ToType())
	bat.Vecs[1] = vector.NewVec(types.T_enum.ToType())
	bat.Vecs[2] = vector.NewVec(types.T_enum.ToType())
	t.Cleanup(func() { bat.Clean(mp) })
	for _, row := range []struct {
		id          int32
		first, last types.Enum
		null        bool
	}{{1, 1, 2, false}, {2, 0, 1, false}, {3, 2, 0, true}} {
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], row.id, false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[1], row.first, false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[2], row.last, row.null, mp))
	}
	bat.SetRowCount(3)
	sqls, err := builder.BuildInsertSQL(t.Context(), bat, types.TS{}, types.TS{})
	require.NoError(t, err)
	require.Len(t, sqls, 3)
	require.Contains(t, string(sqls[0][v2SQLBufReserved:]), "VALUES (1,1,2)")
	require.Contains(t, string(sqls[1][v2SQLBufReserved:]), "SELECT 2,v,1 FROM `dst`.`__mo_cdc_enum_zero`")
	require.Contains(t, string(sqls[1][v2SQLBufReserved:]), "DROP TEMPORARY TABLE IF EXISTS `dst`.`__mo_cdc_enum_zero`")
	require.NotContains(t, string(sqls[1][v2SQLBufReserved:]), "IGNORE INTO `dst`.`t`")
	require.Contains(t, string(sqls[2][v2SQLBufReserved:]), "VALUES (3,2,NULL)")

	builder.tableName = "__MO_CDC_ENUM_ZERO"
	sqls, err = builder.BuildInsertSQL(t.Context(), bat, types.TS{}, types.TS{})
	require.NoError(t, err)
	require.Contains(t, string(sqls[1][v2SQLBufReserved:]), "REPLACE INTO `dst`.`__MO_CDC_ENUM_ZERO` (`id`,`e`,`other`) SELECT 2,v,1 FROM `dst`.`__mo_cdc_enum_zero_1`")

	require.NoError(t, vector.AppendFixed(bat.Vecs[0], int32(4), false, mp))
	require.NoError(t, vector.AppendFixed(bat.Vecs[1], types.Enum(4), false, mp))
	require.NoError(t, vector.AppendFixed(bat.Vecs[2], types.Enum(1), false, mp))
	bat.SetRowCount(4)
	_, err = builder.BuildInsertSQL(t.Context(), bat, types.TS{}, types.TS{})
	require.ErrorContains(t, err, "invalid stored ENUM ordinal")
}

func TestCDCStatementBuilder_BuildInsertSQL(t *testing.T) {
	mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mpool.DeleteMPool(mp)

	tableDef := &plan.TableDef{
		Name: "users",
		Cols: []*plan.ColDef{
			{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}},
			{Name: "name", Typ: plan.Type{Id: int32(types.T_varchar)}},
			{Name: "age", Typ: plan.Type{Id: int32(types.T_int32)}},
		},
		Pkey: &plan.PrimaryKeyDef{
			Names: []string{"id"},
		},
		Name2ColIndex: map[string]int32{"id": 0, "name": 1, "age": 2},
	}

	builder, err := NewCDCStatementBuilder("test_db", "users", tableDef, 1024*1024, false)
	require.NoError(t, err)

	t.Run("SimpleInsert_OneRow", func(t *testing.T) {
		// Create batch with 1 row
		bat := batch.NewWithSize(3)
		bat.Vecs[0] = vector.NewVec(types.T_int32.ToType())
		bat.Vecs[1] = vector.NewVec(types.T_varchar.ToType())
		bat.Vecs[2] = vector.NewVec(types.T_int32.ToType())

		vector.AppendFixed(bat.Vecs[0], int32(1), false, mp)
		vector.AppendBytes(bat.Vecs[1], []byte("Alice"), false, mp)
		vector.AppendFixed(bat.Vecs[2], int32(25), false, mp)
		bat.SetRowCount(1)

		ctx := context.Background()
		fromTs := types.BuildTS(100, 0)
		toTs := types.BuildTS(200, 0)

		sqls, err := builder.BuildInsertSQL(ctx, bat, fromTs, toTs)

		require.NoError(t, err)
		require.Len(t, sqls, 1, "Should generate exactly 1 SQL statement")

		sql := string(sqls[0][v2SQLBufReserved:])
		t.Logf("Generated SQL: %s", sql)

		// Verify SQL structure
		assert.Contains(t, sql, "/* [100-0, 200-0) */")
		assert.Contains(t, sql, "REPLACE INTO `test_db`.`users` VALUES")
		assert.Contains(t, sql, "(1,'Alice',25)")
		assert.True(t, strings.HasSuffix(sql, ";"))
	})

	t.Run("SimpleInsert_MultipleRows", func(t *testing.T) {
		// Create batch with 3 rows
		bat := batch.NewWithSize(3)
		bat.Vecs[0] = vector.NewVec(types.T_int32.ToType())
		bat.Vecs[1] = vector.NewVec(types.T_varchar.ToType())
		bat.Vecs[2] = vector.NewVec(types.T_int32.ToType())

		vector.AppendFixed(bat.Vecs[0], int32(1), false, mp)
		vector.AppendBytes(bat.Vecs[1], []byte("Alice"), false, mp)
		vector.AppendFixed(bat.Vecs[2], int32(25), false, mp)

		vector.AppendFixed(bat.Vecs[0], int32(2), false, mp)
		vector.AppendBytes(bat.Vecs[1], []byte("Bob"), false, mp)
		vector.AppendFixed(bat.Vecs[2], int32(30), false, mp)

		vector.AppendFixed(bat.Vecs[0], int32(3), false, mp)
		vector.AppendBytes(bat.Vecs[1], []byte("Charlie"), false, mp)
		vector.AppendFixed(bat.Vecs[2], int32(35), false, mp)

		bat.SetRowCount(3)

		ctx := context.Background()
		fromTs := types.BuildTS(100, 0)
		toTs := types.BuildTS(200, 0)

		sqls, err := builder.BuildInsertSQL(ctx, bat, fromTs, toTs)

		require.NoError(t, err)
		require.Len(t, sqls, 1)

		sql := string(sqls[0][v2SQLBufReserved:])
		t.Logf("Generated SQL: %s", sql)

		// Verify all rows are included
		assert.Contains(t, sql, "(1,'Alice',25)")
		assert.Contains(t, sql, "(2,'Bob',30)")
		assert.Contains(t, sql, "(3,'Charlie',35)")

		// Verify comma separation
		assert.Contains(t, sql, "),(")
	})

	t.Run("EmptyBatch", func(t *testing.T) {
		bat := batch.NewWithSize(3)
		bat.Vecs[0] = vector.NewVec(types.T_int32.ToType())
		bat.Vecs[1] = vector.NewVec(types.T_varchar.ToType())
		bat.Vecs[2] = vector.NewVec(types.T_int32.ToType())
		bat.SetRowCount(0)

		ctx := context.Background()
		fromTs := types.BuildTS(100, 0)
		toTs := types.BuildTS(200, 0)

		sqls, err := builder.BuildInsertSQL(ctx, bat, fromTs, toTs)

		require.NoError(t, err)
		assert.Nil(t, sqls, "Should return nil for empty batch")
	})

	t.Run("NilBatch", func(t *testing.T) {
		ctx := context.Background()
		fromTs := types.BuildTS(100, 0)
		toTs := types.BuildTS(200, 0)

		sqls, err := builder.BuildInsertSQL(ctx, nil, fromTs, toTs)

		require.NoError(t, err)
		assert.Nil(t, sqls)
	})

	t.Run("NullValues", func(t *testing.T) {
		bat := batch.NewWithSize(3)
		bat.Vecs[0] = vector.NewVec(types.T_int32.ToType())
		bat.Vecs[1] = vector.NewVec(types.T_varchar.ToType())
		bat.Vecs[2] = vector.NewVec(types.T_int32.ToType())

		vector.AppendFixed(bat.Vecs[0], int32(1), false, mp)
		vector.AppendBytes(bat.Vecs[1], nil, true, mp)      // NULL value
		vector.AppendFixed(bat.Vecs[2], int32(0), true, mp) // NULL value
		bat.SetRowCount(1)

		ctx := context.Background()
		fromTs := types.BuildTS(100, 0)
		toTs := types.BuildTS(200, 0)

		sqls, err := builder.BuildInsertSQL(ctx, bat, fromTs, toTs)

		require.NoError(t, err)
		require.Len(t, sqls, 1)

		sql := string(sqls[0][v2SQLBufReserved:])
		t.Logf("Generated SQL: %s", sql)

		// Verify NULL handling
		assert.Contains(t, sql, "(1,NULL,NULL)")
	})

	t.Run("SpecialCharactersInString", func(t *testing.T) {
		bat := batch.NewWithSize(3)
		bat.Vecs[0] = vector.NewVec(types.T_int32.ToType())
		bat.Vecs[1] = vector.NewVec(types.T_varchar.ToType())
		bat.Vecs[2] = vector.NewVec(types.T_int32.ToType())

		vector.AppendFixed(bat.Vecs[0], int32(1), false, mp)
		vector.AppendBytes(bat.Vecs[1], []byte("It's a test"), false, mp) // Single quote
		vector.AppendFixed(bat.Vecs[2], int32(25), false, mp)
		bat.SetRowCount(1)

		ctx := context.Background()
		fromTs := types.BuildTS(100, 0)
		toTs := types.BuildTS(200, 0)

		sqls, err := builder.BuildInsertSQL(ctx, bat, fromTs, toTs)

		require.NoError(t, err)
		require.Len(t, sqls, 1)

		sql := string(sqls[0][v2SQLBufReserved:])
		t.Logf("Generated SQL: %s", sql)

		// Verify special characters are escaped
		assert.Contains(t, sql, "It\\'s a test")
	})
}

func TestCDCStatementBuilder_buildAtomicInsertSQL(t *testing.T) {
	mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mpool.DeleteMPool(mp)

	builder, err := NewCDCStatementBuilder("test_db", "test", createStandardTableDef(), 1024*1024, false)
	require.NoError(t, err)

	atmBatch := NewAtomicBatch(mp)
	defer atmBatch.Close()
	packer := types.NewPacker()
	defer packer.Close()

	// Append source batches in reverse commit order. The atomic iterator must
	// preserve commit order when it builds a single coalesced statement.
	atmBatch.Append(packer, createTestBatchForAtomicBatch(t, mp, types.BuildTS(3, 0), []int32{3}), 2, 0)
	atmBatch.Append(packer, createTestBatchForAtomicBatch(t, mp, types.BuildTS(2, 0), []int32{1, 2}), 2, 0)

	sqls, err := builder.buildAtomicInsertSQL(context.Background(), atmBatch, types.BuildTS(1, 0), types.BuildTS(4, 0))
	require.NoError(t, err)
	require.Len(t, sqls, 1)

	sql := string(sqls[0][v2SQLBufReserved:])
	first := strings.Index(sql, "(1,'test')")
	second := strings.Index(sql, "(2,'test')")
	third := strings.Index(sql, "(3,'test')")
	require.GreaterOrEqual(t, first, 0)
	require.Greater(t, second, first)
	require.Greater(t, third, second)
}

func TestCDCStatementBuilder_BuildInsertSQL_SizeLimit(t *testing.T) {
	mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mpool.DeleteMPool(mp)

	tableDef := &plan.TableDef{
		Name: "large_table",
		Cols: []*plan.ColDef{
			{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}},
			{Name: "data", Typ: plan.Type{Id: int32(types.T_varchar)}},
		},
		Pkey: &plan.PrimaryKeyDef{
			Names: []string{"id"},
		},
		Name2ColIndex: map[string]int32{"id": 0, "data": 1},
	}

	// Small max size to force splitting
	builder, err := NewCDCStatementBuilder("test_db", "large_table", tableDef, 300, false)
	require.NoError(t, err)

	t.Run("SplitLargeBatch", func(t *testing.T) {
		// Create batch with multiple rows
		bat := batch.NewWithSize(2)
		bat.Vecs[0] = vector.NewVec(types.T_int32.ToType())
		bat.Vecs[1] = vector.NewVec(types.T_varchar.ToType())

		// Add rows that will exceed 300 bytes when combined
		for i := 0; i < 10; i++ {
			vector.AppendFixed(bat.Vecs[0], int32(i), false, mp)
			vector.AppendBytes(bat.Vecs[1], []byte(strings.Repeat("X", 20)), false, mp)
		}
		bat.SetRowCount(10)

		ctx := context.Background()
		fromTs := types.BuildTS(100, 0)
		toTs := types.BuildTS(200, 0)

		sqls, err := builder.BuildInsertSQL(ctx, bat, fromTs, toTs)

		require.NoError(t, err)
		assert.Greater(t, len(sqls), 1, "Should split into multiple SQL statements")

		// Verify all SQLs have proper structure
		for i, sql := range sqls {
			sqlStr := string(sql[v2SQLBufReserved:])
			t.Logf("SQL %d (len=%d): %s", i+1, len(sql), sqlStr)

			assert.Contains(t, sqlStr, "REPLACE INTO")
			assert.True(t, strings.HasSuffix(sqlStr, ";"))

			// Each SQL should be within size limit
			assert.LessOrEqual(t, len(sql), 300, "Each SQL should be within size limit")
		}

		// Verify we got multiple SQL statements (proving splitting works)
		assert.GreaterOrEqual(t, len(sqls), 2, "Should split into at least 2 SQL statements")
	})
}

func TestCDCStatementBuilder_BuildPKColumnList(t *testing.T) {
	t.Run("SinglePK", func(t *testing.T) {
		tableDef := &plan.TableDef{
			Name: "test",
			Cols: []*plan.ColDef{
				{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}},
			},
			Pkey:          &plan.PrimaryKeyDef{Names: []string{"id"}},
			Name2ColIndex: map[string]int32{"id": 0},
		}

		builder, err := NewCDCStatementBuilder("db", "test", tableDef, 1024, false)
		require.NoError(t, err)

		pkList := builder.buildPKColumnList()
		assert.Equal(t, "id", pkList)
	})

	t.Run("CompositePK", func(t *testing.T) {
		tableDef := &plan.TableDef{
			Name: "test",
			Cols: []*plan.ColDef{
				{Name: "id1", Typ: plan.Type{Id: int32(types.T_int32)}},
				{Name: "id2", Typ: plan.Type{Id: int32(types.T_int32)}},
				{Name: "id3", Typ: plan.Type{Id: int32(types.T_int32)}},
			},
			Pkey:          &plan.PrimaryKeyDef{Names: []string{"id1", "id2", "id3"}},
			Name2ColIndex: map[string]int32{"id1": 0, "id2": 1, "id3": 2},
		}

		builder, err := NewCDCStatementBuilder("db", "test", tableDef, 1024, false)
		require.NoError(t, err)

		pkList := builder.buildPKColumnList()
		assert.Equal(t, "(id1,id2,id3)", pkList)
	})
}

func TestCDCStatementBuilder_EstimateRowSize(t *testing.T) {
	tableDef := &plan.TableDef{
		Name: "test",
		Cols: []*plan.ColDef{
			{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}},
			{Name: "name", Typ: plan.Type{Id: int32(types.T_varchar)}},
			{Name: "age", Typ: plan.Type{Id: int32(types.T_int32)}},
		},
		Pkey:          &plan.PrimaryKeyDef{Names: []string{"id"}},
		Name2ColIndex: map[string]int32{"id": 0, "name": 1, "age": 2},
	}

	builder, err := NewCDCStatementBuilder("db", "test", tableDef, 1024, false)
	require.NoError(t, err)

	t.Run("EstimateInsertSize", func(t *testing.T) {
		size := builder.EstimateInsertRowSize()
		// 3 columns * 50 bytes = 150 bytes
		assert.Equal(t, 150, size)
	})

	t.Run("EstimateDeleteSize_SinglePK", func(t *testing.T) {
		size := builder.EstimateDeleteRowSize()
		assert.Equal(t, 50, size)
	})
}

// Additional test cases based on old sinker tests

func TestCDCStatementBuilder_BuildDeleteSQL_SinglePK(t *testing.T) {
	mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mpool.DeleteMPool(mp)

	tableDef := &plan.TableDef{
		Name: "users",
		Cols: []*plan.ColDef{
			{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}},
			{Name: "name", Typ: plan.Type{Id: int32(types.T_varchar)}},
		},
		Pkey:          &plan.PrimaryKeyDef{Names: []string{"id"}},
		Name2ColIndex: map[string]int32{"id": 0, "name": 1},
	}

	builder, err := NewCDCStatementBuilder("test_db", "users", tableDef, 1024*1024, false)
	require.NoError(t, err)

	t.Run("DeleteSingleRow", func(t *testing.T) {
		// Create AtomicBatch
		atmBatch := NewAtomicBatch(mp)
		packer := types.NewPacker()
		defer packer.Close()

		// Create batch with PK and TS columns
		// For single PK, the layout is: [pk_col, ts_col]
		bat := batch.New([]string{"id", "ts"})
		bat.Vecs[0] = vector.NewVec(types.T_int32.ToType())
		bat.Vecs[1] = vector.NewVec(types.T_TS.ToType())

		vector.AppendFixed(bat.Vecs[0], int32(5), false, mp)
		vector.AppendFixed(bat.Vecs[1], types.BuildTS(150, 0), false, mp)
		bat.SetRowCount(1)

		// Append to atomic batch (tsColIdx=1, pkColIdx=0)
		atmBatch.Append(packer, bat, 1, 0)

		ctx := context.Background()
		fromTs := types.BuildTS(100, 0)
		toTs := types.BuildTS(200, 0)

		sqls, err := builder.BuildDeleteSQL(ctx, atmBatch, fromTs, toTs)

		require.NoError(t, err)
		require.Len(t, sqls, 1)

		sql := string(sqls[0][v2SQLBufReserved:])
		t.Logf("Generated DELETE SQL: %s", sql)

		// Verify SQL structure for single PK
		assert.Contains(t, sql, "/* [100-0, 200-0) */")
		assert.Contains(t, sql, "DELETE FROM `test_db`.`users`")
		assert.Contains(t, sql, "WHERE id IN")
		assert.Contains(t, sql, "(5)")
		assert.True(t, strings.HasSuffix(sql, ");"))
	})

	t.Run("DeleteMultipleRows", func(t *testing.T) {
		atmBatch := NewAtomicBatch(mp)
		packer := types.NewPacker()
		defer packer.Close()

		// Create batch with 3 rows
		bat := batch.New([]string{"id", "ts"})
		bat.Vecs[0] = vector.NewVec(types.T_int32.ToType())
		bat.Vecs[1] = vector.NewVec(types.T_TS.ToType())

		for i := 0; i < 3; i++ {
			vector.AppendFixed(bat.Vecs[0], int32(10+i), false, mp)
			vector.AppendFixed(bat.Vecs[1], types.BuildTS(150, 0), false, mp)
		}
		bat.SetRowCount(3)

		atmBatch.Append(packer, bat, 1, 0)

		ctx := context.Background()
		fromTs := types.BuildTS(100, 0)
		toTs := types.BuildTS(200, 0)

		sqls, err := builder.BuildDeleteSQL(ctx, atmBatch, fromTs, toTs)

		require.NoError(t, err)
		require.Len(t, sqls, 1)

		sql := string(sqls[0][v2SQLBufReserved:])
		t.Logf("Generated DELETE SQL: %s", sql)

		// Verify all PK values are included
		assert.Contains(t, sql, "WHERE id IN")
		// The order might vary due to btree, so just check they're all present
		assert.Contains(t, sql, "(10)")
		assert.Contains(t, sql, "(11)")
		assert.Contains(t, sql, "(12)")
	})

	t.Run("EmptyAtomicBatch", func(t *testing.T) {
		atmBatch := NewAtomicBatch(mp)

		ctx := context.Background()
		fromTs := types.BuildTS(100, 0)
		toTs := types.BuildTS(200, 0)

		sqls, err := builder.BuildDeleteSQL(ctx, atmBatch, fromTs, toTs)

		require.NoError(t, err)
		assert.Nil(t, sqls)
	})
}

func TestCDCStatementBuilder_BuildDeleteSQL_CompositePK_MySQL(t *testing.T) {
	mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mpool.DeleteMPool(mp)

	tableDef := &plan.TableDef{
		Name: "orders",
		Cols: []*plan.ColDef{
			{Name: "order_id", Typ: plan.Type{Id: int32(types.T_int32)}},
			{Name: "customer_id", Typ: plan.Type{Id: int32(types.T_int32)}},
			{Name: "amount", Typ: plan.Type{Id: int32(types.T_float64)}},
		},
		Pkey:          &plan.PrimaryKeyDef{Names: []string{"order_id", "customer_id"}},
		Name2ColIndex: map[string]int32{"order_id": 0, "customer_id": 1, "amount": 2},
	}

	// MySQL mode (isMO = false)
	builder, err := NewCDCStatementBuilder("test_db", "orders", tableDef, 1024*1024, false)
	require.NoError(t, err)
	assert.False(t, builder.isSinglePK)

	t.Run("CompositePK_MySQL_Format", func(t *testing.T) {
		atmBatch := NewAtomicBatch(mp)
		packer := types.NewPacker()
		defer packer.Close()

		// For composite PK, need to create a batch with composite PK column
		// The composite PK is stored as a packed value in a single column
		// Layout: [composited_pk, ts]
		bat := batch.New([]string{"cpk", "ts"})
		bat.Vecs[0] = vector.NewVec(types.T_varchar.ToType()) // Packed composite PK
		bat.Vecs[1] = vector.NewVec(types.T_TS.ToType())

		// For the actual test, we'll append and let it encode
		// Then verify the SQL format is correct
		vector.AppendFixed(bat.Vecs[1], types.BuildTS(150, 0), false, mp)

		// Pack (order_id=1, customer_id=100) as tuple manually
		packer.EncodeInt32(1)
		packer.EncodeInt32(100)
		pkBytes := packer.GetBuf()

		vector.AppendBytes(bat.Vecs[0], pkBytes, false, mp)
		bat.SetRowCount(1)

		atmBatch.Append(packer, bat, 1, 0)

		ctx := context.Background()
		fromTs := types.BuildTS(100, 0)
		toTs := types.BuildTS(200, 0)

		sqls, err := builder.BuildDeleteSQL(ctx, atmBatch, fromTs, toTs)

		require.NoError(t, err)
		require.Len(t, sqls, 1)

		sql := string(sqls[0][v2SQLBufReserved:])
		t.Logf("Generated DELETE SQL (MySQL format): %s", sql)

		// MySQL format: WHERE (order_id,customer_id) IN ((val1,val2))
		assert.Contains(t, sql, "DELETE FROM `test_db`.`orders`")
		assert.Contains(t, sql, "WHERE (order_id,customer_id) IN")
		assert.Contains(t, sql, "(1,100)")
		assert.True(t, strings.HasSuffix(sql, ");"))
	})
}

func TestCDCStatementBuilder_BuildDeleteSQL_CompositePK_MO(t *testing.T) {
	mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mpool.DeleteMPool(mp)

	tableDef := &plan.TableDef{
		Name: "orders",
		Cols: []*plan.ColDef{
			{Name: "order_id", Typ: plan.Type{Id: int32(types.T_int32)}},
			{Name: "customer_id", Typ: plan.Type{Id: int32(types.T_int32)}},
			{Name: "amount", Typ: plan.Type{Id: int32(types.T_float64)}},
		},
		Pkey:          &plan.PrimaryKeyDef{Names: []string{"order_id", "customer_id"}},
		Name2ColIndex: map[string]int32{"order_id": 0, "customer_id": 1, "amount": 2},
	}

	// MO mode (isMO = true)
	builder, err := NewCDCStatementBuilder("test_db", "orders", tableDef, 1024*1024, true)
	require.NoError(t, err)
	assert.False(t, builder.isSinglePK)

	t.Run("CompositePK_MO_Format_SingleRow", func(t *testing.T) {
		atmBatch := NewAtomicBatch(mp)
		packer := types.NewPacker()
		defer packer.Close()

		bat := batch.New([]string{"cpk", "ts"})
		bat.Vecs[0] = vector.NewVec(types.T_varchar.ToType())
		bat.Vecs[1] = vector.NewVec(types.T_TS.ToType())

		vector.AppendFixed(bat.Vecs[1], types.BuildTS(150, 0), false, mp)

		// Pack (order_id=1, customer_id=100) as tuple
		packer.EncodeInt32(1)
		packer.EncodeInt32(100)
		pkBytes := packer.GetBuf()

		vector.AppendBytes(bat.Vecs[0], pkBytes, false, mp)
		bat.SetRowCount(1)

		atmBatch.Append(packer, bat, 1, 0)

		ctx := context.Background()
		fromTs := types.BuildTS(100, 0)
		toTs := types.BuildTS(200, 0)

		sqls, err := builder.BuildDeleteSQL(ctx, atmBatch, fromTs, toTs)

		require.NoError(t, err)
		require.Len(t, sqls, 1)

		sql := string(sqls[0][v2SQLBufReserved:])
		t.Logf("Generated DELETE SQL (MO format): %s", sql)

		// MO format: WHERE order_id=1 AND customer_id=100
		assert.Contains(t, sql, "DELETE FROM `test_db`.`orders`")
		assert.Contains(t, sql, "WHERE order_id=1 and customer_id=100")
		assert.True(t, strings.HasSuffix(sql, ";"))
	})

	t.Run("CompositePK_MO_Format_MultipleRows", func(t *testing.T) {
		atmBatch := NewAtomicBatch(mp)
		packer := types.NewPacker()
		defer packer.Close()

		bat := batch.New([]string{"cpk", "ts"})
		bat.Vecs[0] = vector.NewVec(types.T_varchar.ToType())
		bat.Vecs[1] = vector.NewVec(types.T_TS.ToType())

		// Add multiple rows
		tuples := [][]any{
			{int32(1), int32(100)},
			{int32(2), int32(200)},
			{int32(3), int32(300)},
		}

		for _, tuple := range tuples {
			vector.AppendFixed(bat.Vecs[1], types.BuildTS(150, 0), false, mp)

			// Encode tuple manually
			packer.Reset()
			packer.EncodeInt32(tuple[0].(int32))
			packer.EncodeInt32(tuple[1].(int32))
			pkBytes := packer.GetBuf()

			vector.AppendBytes(bat.Vecs[0], pkBytes, false, mp)
		}
		bat.SetRowCount(3)

		atmBatch.Append(packer, bat, 1, 0)

		ctx := context.Background()
		fromTs := types.BuildTS(100, 0)
		toTs := types.BuildTS(200, 0)

		sqls, err := builder.BuildDeleteSQL(ctx, atmBatch, fromTs, toTs)

		require.NoError(t, err)
		require.Len(t, sqls, 1)

		sql := string(sqls[0][v2SQLBufReserved:])
		t.Logf("Generated DELETE SQL (MO format): %s", sql)

		// MO format: WHERE order_id=1 AND customer_id=100 OR order_id=2 AND customer_id=200 OR ...
		assert.Contains(t, sql, "DELETE FROM `test_db`.`orders`")
		assert.Contains(t, sql, "order_id=1 and customer_id=100")
		assert.Contains(t, sql, "order_id=2 and customer_id=200")
		assert.Contains(t, sql, "order_id=3 and customer_id=300")
		assert.Contains(t, sql, " or ")
		assert.True(t, strings.HasSuffix(sql, ";"))
	})
}

func TestCDCStatementBuilder_VariousDataTypes(t *testing.T) {
	mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mpool.DeleteMPool(mp)

	tableDef := &plan.TableDef{
		Name: "type_test",
		Cols: []*plan.ColDef{
			{Name: "col_uint64", Typ: plan.Type{Id: int32(types.T_uint64)}},
			{Name: "col_varchar", Typ: plan.Type{Id: int32(types.T_varchar)}},
			{Name: "col_bool", Typ: plan.Type{Id: int32(types.T_bool)}},
			{Name: "col_float64", Typ: plan.Type{Id: int32(types.T_float64)}},
		},
		Pkey: &plan.PrimaryKeyDef{Names: []string{"col_uint64"}},
		Name2ColIndex: map[string]int32{
			"col_uint64": 0, "col_varchar": 1, "col_bool": 2, "col_float64": 3,
		},
	}

	builder, err := NewCDCStatementBuilder("test_db", "type_test", tableDef, 1024*1024, false)
	require.NoError(t, err)

	t.Run("MultipleDataTypes", func(t *testing.T) {
		bat := batch.NewWithSize(4)
		bat.Vecs[0] = vector.NewVec(types.T_uint64.ToType())
		bat.Vecs[1] = vector.NewVec(types.T_varchar.ToType())
		bat.Vecs[2] = vector.NewVec(types.T_bool.ToType())
		bat.Vecs[3] = vector.NewVec(types.T_float64.ToType())

		vector.AppendFixed(bat.Vecs[0], uint64(12345), false, mp)
		vector.AppendBytes(bat.Vecs[1], []byte("test"), false, mp)
		vector.AppendFixed(bat.Vecs[2], true, false, mp)
		vector.AppendFixed(bat.Vecs[3], float64(3.14), false, mp)
		bat.SetRowCount(1)

		ctx := context.Background()
		fromTs := types.BuildTS(100, 0)
		toTs := types.BuildTS(200, 0)

		sqls, err := builder.BuildInsertSQL(ctx, bat, fromTs, toTs)

		require.NoError(t, err)
		require.Len(t, sqls, 1)

		sql := string(sqls[0][v2SQLBufReserved:])
		t.Logf("Generated SQL: %s", sql)

		assert.Contains(t, sql, "12345")  // uint64
		assert.Contains(t, sql, "'test'") // varchar
		assert.Contains(t, sql, "true")   // bool
		assert.Contains(t, sql, "3.14")   // float64
	})
}

func TestCDCStatementBuilder_StringEscaping(t *testing.T) {
	mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mpool.DeleteMPool(mp)

	tableDef := &plan.TableDef{
		Name: "test",
		Cols: []*plan.ColDef{
			{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}},
			{Name: "text", Typ: plan.Type{Id: int32(types.T_varchar)}},
		},
		Pkey:          &plan.PrimaryKeyDef{Names: []string{"id"}},
		Name2ColIndex: map[string]int32{"id": 0, "text": 1},
	}

	builder, err := NewCDCStatementBuilder("test_db", "test", tableDef, 1024*1024, false)
	require.NoError(t, err)

	testCases := []struct {
		name     string
		input    string
		expected string
	}{
		{
			name:     "Backslash",
			input:    "path\\to\\file",
			expected: "path\\\\to\\\\file",
		},
		{
			name:     "SingleQuote",
			input:    "It's",
			expected: "It\\'s",
		},
		{
			name:     "BackslashAndQuote",
			input:    "path\\'s",
			expected: "path\\\\\\'s",
		},
		{
			name:     "EmptyString",
			input:    "",
			expected: "''",
		},
		{
			name:     "Unicode",
			input:    "测试_中文",
			expected: "测试_中文",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			bat := batch.NewWithSize(2)
			bat.Vecs[0] = vector.NewVec(types.T_int32.ToType())
			bat.Vecs[1] = vector.NewVec(types.T_varchar.ToType())

			vector.AppendFixed(bat.Vecs[0], int32(1), false, mp)
			vector.AppendBytes(bat.Vecs[1], []byte(tc.input), false, mp)
			bat.SetRowCount(1)

			ctx := context.Background()
			fromTs := types.BuildTS(100, 0)
			toTs := types.BuildTS(200, 0)

			sqls, err := builder.BuildInsertSQL(ctx, bat, fromTs, toTs)

			require.NoError(t, err)
			require.Len(t, sqls, 1)

			sql := string(sqls[0][v2SQLBufReserved:])
			t.Logf("Input: %q -> SQL: %s", tc.input, sql)

			assert.Contains(t, sql, tc.expected, "Should properly handle: %s", tc.name)
		})
	}
}

func TestCDCStatementBuilder_LargeValues(t *testing.T) {
	mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mpool.DeleteMPool(mp)

	tableDef := &plan.TableDef{
		Name: "test",
		Cols: []*plan.ColDef{
			{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}},
			{Name: "data", Typ: plan.Type{Id: int32(types.T_varchar)}},
		},
		Pkey:          &plan.PrimaryKeyDef{Names: []string{"id"}},
		Name2ColIndex: map[string]int32{"id": 0, "data": 1},
	}

	builder, err := NewCDCStatementBuilder("test_db", "test", tableDef, 1024*1024, false)
	require.NoError(t, err)

	t.Run("VeryLongString", func(t *testing.T) {
		bat := batch.NewWithSize(2)
		bat.Vecs[0] = vector.NewVec(types.T_int32.ToType())
		bat.Vecs[1] = vector.NewVec(types.T_varchar.ToType())

		longStr := strings.Repeat("A", 10000)
		vector.AppendFixed(bat.Vecs[0], int32(1), false, mp)
		vector.AppendBytes(bat.Vecs[1], []byte(longStr), false, mp)
		bat.SetRowCount(1)

		ctx := context.Background()
		fromTs := types.BuildTS(100, 0)
		toTs := types.BuildTS(200, 0)

		sqls, err := builder.BuildInsertSQL(ctx, bat, fromTs, toTs)

		require.NoError(t, err)
		require.Len(t, sqls, 1)

		sql := string(sqls[0][v2SQLBufReserved:])
		assert.Contains(t, sql, longStr)
		assert.Greater(t, len(sql), 10000)
	})
}

func TestCompositeDeleteDecimalScale(t *testing.T) {
	packer := types.NewPacker()
	defer packer.Close()
	packer.EncodeInt32(1)
	d, err := types.ParseDecimal128("9007199254740992.01", 20, 2)
	require.NoError(t, err)
	packer.EncodeDecimal128(d)

	builder := CDCStatementBuilder{
		isMO:       true,
		pkColNames: []string{"id", "d"},
		pkColTypes: []*types.Type{{Oid: types.T_int32}, {Oid: types.T_decimal128, Width: 20, Scale: 2}},
	}
	row, err := builder.formatDeleteRow(context.Background(), packer.GetBuf())
	require.NoError(t, err)
	require.Equal(t, "id=1 and d=cast('9007199254740992.01' as decimal(20,2))", string(row))
}

func TestCompositeDeleteNativeLiterals(t *testing.T) {
	packer := types.NewPacker()
	defer packer.Close()
	packer.EncodeDecimal64(1234)
	packer.EncodeDatetime(types.DatetimeFromClock(2026, 1, 2, 3, 4, 5, 678900))
	packer.EncodeTime(types.TimeFromClock(true, 12, 34, 56, 987000))
	packer.EncodeUuid(types.Uuid{15: 1})

	builder := CDCStatementBuilder{pkColTypes: []*types.Type{
		{Oid: types.T_decimal64, Width: 12, Scale: 3}, {Oid: types.T_datetime, Scale: 4},
		{Oid: types.T_time, Scale: 2}, {Oid: types.T_uuid},
	}}
	row, err := builder.formatDeleteRow(t.Context(), packer.GetBuf())
	require.NoError(t, err)
	require.Equal(t, "(cast('1.234' as decimal(12,3)),'2026-01-02 03:04:05.6789','-12:34:56.98','00000000-0000-0000-0000-000000000001')", string(row))
}

func TestCompositeDeleteTimestampRequiresSinkTimeZone(t *testing.T) {
	packer := types.NewPacker()
	defer packer.Close()
	packer.EncodeInt32(1)
	packer.EncodeTimestamp(types.FromClockUTC(2026, 3, 4, 8, 0, 0, 0))
	builder := CDCStatementBuilder{pkColTypes: []*types.Type{{Oid: types.T_int32}, {Oid: types.T_timestamp}}}
	row, err := builder.formatDeleteRow(t.Context(), packer.GetBuf())
	require.ErrorContains(t, err, "sink time zone")
	require.Empty(t, row)
}

func TestCompositeDeleteLegacyDecimalAndDecimal256(t *testing.T) {
	packer := types.NewPacker()
	defer packer.Close()
	// A pre-upgrade DECIMAL(1,0) can hold 10. Casting it back to DECIMAL(1,0) clamps it to 9.
	packer.EncodeDecimal64(10)
	d, err := types.ParseDecimal256("12345678901234567890123456789012345678.99", 40, 2)
	require.NoError(t, err)
	packer.EncodeDecimal256(d)
	digits := strings.Repeat("9", 38)
	subunit, err := types.ParseDecimal128("-."+digits, 38, 38)
	require.NoError(t, err)
	packer.EncodeDecimal128(subunit)
	builder := CDCStatementBuilder{pkColTypes: []*types.Type{
		{Oid: types.T_decimal64, Width: 1}, {Oid: types.T_decimal256, Width: 40, Scale: 2},
		{Oid: types.T_decimal128, Width: 38, Scale: 38},
	}}
	row, err := builder.formatDeleteRow(t.Context(), packer.GetBuf())
	require.NoError(t, err)
	require.Equal(t, "(cast('10' as decimal(2,0)),cast('12345678901234567890123456789012345678.99' as decimal(40,2)),-."+digits+")", string(row))
}

func TestCompositeDeleteLegacyDecimal256Scale(t *testing.T) {
	d, err := (types.Decimal256{B0_63: 100000}).Scale(60)
	require.NoError(t, err)
	packer := types.NewPacker()
	defer packer.Close()
	packer.EncodeInt32(1)
	packer.EncodeDecimal256(d)
	builder := CDCStatementBuilder{isMO: true, pkColNames: []string{"id", "d"},
		pkColTypes: []*types.Type{{Oid: types.T_int32}, {Oid: types.T_decimal256, Width: 65, Scale: 60}}}
	row, err := builder.formatDeleteRow(t.Context(), packer.GetBuf())
	require.NoError(t, err)
	require.Equal(t, "id=1 and d=cast('100000' as decimal(65,0))", string(row))
}

func TestStatementBuilderRejectsOversizedRowAfterSplit(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	defer mpool.DeleteMPool(mp)
	def := &plan.TableDef{
		Cols: []*plan.ColDef{{Name: "k", Typ: plan.Type{Id: int32(types.T_varchar)}}},
		Pkey: &plan.PrimaryKeyDef{Names: []string{"k"}}, Name2ColIndex: map[string]int32{"k": 0},
	}
	builder, err := NewCDCStatementBuilder("db", "t", def, 128, false)
	require.NoError(t, err)
	bat := batch.New([]string{"k", "ts"})
	bat.Vecs[0] = vector.NewVec(types.T_varchar.ToType())
	bat.Vecs[1] = vector.NewVec(types.T_TS.ToType())
	from, to := types.BuildTS(1, 0), types.BuildTS(2, 0)
	for i, key := range []string{"a", strings.Repeat("z", 128)} {
		require.NoError(t, vector.AppendBytes(bat.Vecs[0], []byte(key), false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[1], types.BuildTS(1, uint32(i)), false, mp))
	}
	bat.SetRowCount(2)
	atm := NewAtomicBatch(mp)
	defer atm.Close()
	packer := types.NewPacker()
	defer packer.Close()
	atm.Append(packer, bat, 1, 0)

	statements, err := builder.BuildInsertSQL(t.Context(), bat, from, to)
	assert.ErrorContains(t, err, "single row too large")
	assert.Empty(t, statements)
	statements, err = builder.BuildDeleteSQL(t.Context(), atm, from, to)
	assert.ErrorContains(t, err, "single row too large")
	assert.Empty(t, statements)
}
