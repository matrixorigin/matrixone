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

package cdc

import (
	"context"
	"sync"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestCDCResolveInsertBatchColIndices(t *testing.T) {
	t.Run("single PK with trailing rowid", func(t *testing.T) {
		def := &plan.TableDef{
			Cols: []*plan.ColDef{
				{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}},
				{Name: "name", Typ: plan.Type{Id: int32(types.T_varchar)}},
				{Name: catalog.Row_ID, Hidden: true, Typ: plan.Type{Id: int32(types.T_Rowid)}},
			},
			Pkey:          &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
			Name2ColIndex: map[string]int32{"id": 0, "name": 1, catalog.Row_ID: 2},
		}
		tsIdx, pkIdx, err := resolveInsertBatchColIndices(def)
		require.NoError(t, err)
		require.Equal(t, 2, tsIdx)
		require.Equal(t, 0, pkIdx)
	})

	t.Run("standard trailing composite PK", func(t *testing.T) {
		def := &plan.TableDef{
			Cols: []*plan.ColDef{
				{Name: "a", Typ: plan.Type{Id: int32(types.T_int32)}},
				{Name: "b", Typ: plan.Type{Id: int32(types.T_int32)}},
				{Name: catalog.CPrimaryKeyColName, Hidden: true, Typ: plan.Type{Id: int32(types.T_varchar)}},
				{Name: catalog.Row_ID, Hidden: true, Typ: plan.Type{Id: int32(types.T_Rowid)}},
			},
			Pkey: &plan.PrimaryKeyDef{
				PkeyColName: catalog.CPrimaryKeyColName,
				Names:       []string{"a", "b"},
			},
			Name2ColIndex: map[string]int32{
				"a":                        0,
				"b":                        1,
				catalog.CPrimaryKeyColName: 2,
				catalog.Row_ID:             3,
			},
		}
		tsIdx, pkIdx, err := resolveInsertBatchColIndices(def)
		require.NoError(t, err)
		require.Equal(t, 3, tsIdx)
		require.Equal(t, 2, pkIdx)
	})

	t.Run("evolved composite PK with tail ADD COLUMN", func(t *testing.T) {
		def := makeCDCEvolvedCompositePKTableDef()
		tsIdx, pkIdx, err := resolveInsertBatchColIndices(def)
		require.NoError(t, err)
		require.Equal(t, 4, tsIdx)
		require.Equal(t, 2, pkIdx)
	})

	t.Run("evolved composite PK fallback when PkeyColName empty", func(t *testing.T) {
		def := makeCDCEvolvedCompositePKTableDef()
		def.Pkey.PkeyColName = ""
		tsIdx, pkIdx, err := resolveInsertBatchColIndices(def)
		require.NoError(t, err)
		require.Equal(t, 4, tsIdx)
		require.Equal(t, 2, pkIdx)
	})

	t.Run("fake PK with tail ADD COLUMN", func(t *testing.T) {
		def := &plan.TableDef{
			Cols: []*plan.ColDef{
				{Name: "v", Typ: plan.Type{Id: int32(types.T_varchar)}},
				{Name: catalog.FakePrimaryKeyColName, Hidden: true, Typ: plan.Type{Id: int32(types.T_uint64)}},
				{Name: "x", Typ: plan.Type{Id: int32(types.T_int32)}},
				{Name: catalog.Row_ID, Hidden: true, Typ: plan.Type{Id: int32(types.T_Rowid)}},
			},
			Pkey: &plan.PrimaryKeyDef{
				PkeyColName: catalog.FakePrimaryKeyColName,
				Names:       []string{catalog.FakePrimaryKeyColName},
			},
			Name2ColIndex: map[string]int32{
				"v":                           0,
				catalog.FakePrimaryKeyColName: 1,
				"x":                           2,
				catalog.Row_ID:                3,
			},
		}
		tsIdx, pkIdx, err := resolveInsertBatchColIndices(def)
		require.NoError(t, err)
		require.Equal(t, 3, tsIdx)
		require.Equal(t, 1, pkIdx)
	})

	t.Run("non-trailing rowid before composite PK", func(t *testing.T) {
		def := &plan.TableDef{
			Cols: []*plan.ColDef{
				{Name: "a", Typ: plan.Type{Id: int32(types.T_int32)}},
				{Name: catalog.Row_ID, Hidden: true, Typ: plan.Type{Id: int32(types.T_Rowid)}},
				{Name: "b", Typ: plan.Type{Id: int32(types.T_int32)}},
				{Name: catalog.CPrimaryKeyColName, Hidden: true, Typ: plan.Type{Id: int32(types.T_varchar)}},
				{Name: "x", Typ: plan.Type{Id: int32(types.T_int32)}},
			},
			Pkey: &plan.PrimaryKeyDef{
				PkeyColName: catalog.CPrimaryKeyColName,
				Names:       []string{"a", "b"},
			},
			Name2ColIndex: map[string]int32{
				"a":                        0,
				catalog.Row_ID:             1,
				"b":                        2,
				catalog.CPrimaryKeyColName: 3,
				"x":                        4,
			},
		}
		tsIdx, pkIdx, err := resolveInsertBatchColIndices(def)
		require.NoError(t, err)
		require.Equal(t, 4, tsIdx)
		require.Equal(t, 2, pkIdx)
	})

	t.Run("fail closed on invalid metadata", func(t *testing.T) {
		cases := []struct {
			name string
			def  *plan.TableDef
		}{
			{name: "nil tableDef", def: nil},
			{name: "empty cols", def: &plan.TableDef{Pkey: &plan.PrimaryKeyDef{PkeyColName: "id"}}},
			{name: "nil pkey", def: &plan.TableDef{Cols: []*plan.ColDef{{Name: "id"}}}},
			{name: "empty pkey", def: &plan.TableDef{Cols: []*plan.ColDef{{Name: "id"}}, Pkey: &plan.PrimaryKeyDef{}}},
			{
				name: "missing composite pk column",
				def: &plan.TableDef{
					Cols: []*plan.ColDef{
						{Name: "a", Typ: plan.Type{Id: int32(types.T_int32)}},
						{Name: "b", Typ: plan.Type{Id: int32(types.T_int32)}},
						{Name: "x", Typ: plan.Type{Id: int32(types.T_int32)}},
						{Name: catalog.Row_ID, Hidden: true, Typ: plan.Type{Id: int32(types.T_Rowid)}},
					},
					Pkey: &plan.PrimaryKeyDef{PkeyColName: catalog.CPrimaryKeyColName, Names: []string{"a", "b"}},
				},
			},
			{
				name: "missing single pk column",
				def: &plan.TableDef{
					Cols: []*plan.ColDef{
						{Name: "a", Typ: plan.Type{Id: int32(types.T_int32)}},
						{Name: catalog.Row_ID, Hidden: true, Typ: plan.Type{Id: int32(types.T_Rowid)}},
					},
					Pkey: &plan.PrimaryKeyDef{PkeyColName: "missing", Names: []string{"missing"}},
				},
			},
			{
				name: "rowid as pk column",
				def: &plan.TableDef{
					Cols: []*plan.ColDef{
						{Name: "a", Typ: plan.Type{Id: int32(types.T_int32)}},
						{Name: catalog.Row_ID, Hidden: true, Typ: plan.Type{Id: int32(types.T_Rowid)}},
					},
					Pkey: &plan.PrimaryKeyDef{PkeyColName: catalog.Row_ID, Names: []string{catalog.Row_ID}},
				},
			},
			{
				name: "mismatched Name2ColIndex",
				def: func() *plan.TableDef {
					d := makeCDCEvolvedCompositePKTableDef()
					d.Name2ColIndex[catalog.CPrimaryKeyColName] = 3
					return d
				}(),
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				_, _, err := resolveInsertBatchColIndices(tc.def)
				require.Error(t, err)
			})
		}
	})
}

func makeCDCEvolvedCompositePKTableDef() *plan.TableDef {
	return &plan.TableDef{
		Name: "t_cpk",
		Cols: []*plan.ColDef{
			{Name: "a", Typ: plan.Type{Id: int32(types.T_int32)}},
			{Name: "b", Typ: plan.Type{Id: int32(types.T_int32)}},
			{Name: catalog.CPrimaryKeyColName, Hidden: true, Typ: plan.Type{Id: int32(types.T_varchar)}},
			{Name: "x", Typ: plan.Type{Id: int32(types.T_int32)}},
			{Name: catalog.Row_ID, Hidden: true, Typ: plan.Type{Id: int32(types.T_Rowid)}},
		},
		Pkey: &plan.PrimaryKeyDef{
			PkeyColName: catalog.CPrimaryKeyColName,
			Names:       []string{"a", "b"},
		},
		Name2ColIndex: map[string]int32{
			"a":                        0,
			"b":                        1,
			catalog.CPrimaryKeyColName: 2,
			"x":                        3,
			catalog.Row_ID:             4,
		},
	}
}

func makeCDCEvolvedCompositePKInsertBatch(
	t *testing.T,
	mp *mpool.MPool,
	rows [][3]int32, // {a, b, x}
	ts types.TS,
) *batch.Batch {
	t.Helper()
	bat := batch.NewWithSize(5)
	bat.Vecs[0] = vector.NewVec(types.T_int32.ToType(), mp)
	bat.Vecs[1] = vector.NewVec(types.T_int32.ToType(), mp)
	bat.Vecs[2] = vector.NewVec(types.T_varchar.ToType(), mp) // __mo_cpkey_col
	bat.Vecs[3] = vector.NewVec(types.T_int32.ToType(), mp)   // x
	bat.Vecs[4] = vector.NewVec(types.T_TS.ToType(), mp)      // commit-ts

	packer := types.NewPacker()
	defer packer.Close()
	for _, r := range rows {
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], r[0], false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[1], r[1], false, mp))
		packer.Reset()
		packer.EncodeInt32(r[0])
		packer.EncodeInt32(r[1])
		require.NoError(t, vector.AppendBytes(bat.Vecs[2], packer.GetBuf(), false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[3], r[2], false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[4], ts, false, mp))
	}
	bat.SetRowCount(len(rows))
	return bat
}

func makeCDCEvolvedCompositePKDeleteBatch(
	t *testing.T,
	mp *mpool.MPool,
	keys [][2]int32, // {a, b}
	ts types.TS,
) *batch.Batch {
	t.Helper()
	bat := batch.NewWithSize(2)
	bat.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), mp) // __mo_cpkey_col
	bat.Vecs[1] = vector.NewVec(types.T_TS.ToType(), mp)      // commit-ts

	packer := types.NewPacker()
	defer packer.Close()
	for _, k := range keys {
		packer.Reset()
		packer.EncodeInt32(k[0])
		packer.EncodeInt32(k[1])
		require.NoError(t, vector.AppendBytes(bat.Vecs[0], packer.GetBuf(), false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[1], ts, false, mp))
	}
	bat.SetRowCount(len(keys))
	return bat
}

type captureTailSinker struct {
	mockDataProcessorSinker
	lastOutput *DecoderOutput
}

func (s *captureTailSinker) Sink(_ context.Context, data *DecoderOutput) {
	if data.outputTyp == OutputTypeTail {
		s.lastOutput = data
	}
}

func TestTableChangeStreamAndSQLBuilder_EvolvedCompositePK(t *testing.T) {
	mp := newBuilderTestMPool(t)
	tableDef := makeCDCEvolvedCompositePKTableDef()

	sinker := &captureTailSinker{mockDataProcessorSinker: mockDataProcessorSinker{mockSinker: &mockSinker{}}}
	updater := newMockWatermarkUpdater()
	packerPool := fileservice.NewPool(
		16,
		func() *types.Packer { return types.NewPacker() },
		func(packer *types.Packer) { packer.Reset() },
		func(packer *types.Packer) { packer.Close() },
	)
	stream := NewTableChangeStream(
		nil, nil, mp, packerPool,
		1, "task_cpk",
		&DbTableInfo{SourceDbName: "db1", SourceTblName: "t_cpk", SinkDbName: "db1", SinkTblName: "t_cpk"},
		sinker, updater, tableDef,
		false, &sync.Map{}, types.TS{}, types.TS{}, false, 0,
	)
	defer stream.Close()

	require.NoError(t, stream.colIdxErr)
	require.Equal(t, 4, stream.insTsColIdx)
	require.Equal(t, 2, stream.insCompositedPkColIdx)
	require.Equal(t, 4, stream.dataProcessor.insTsColIdx)
	require.Equal(t, 2, stream.dataProcessor.insCompositedPkColIdx)

	fromTs := types.BuildTS(100, 0)
	toTs := types.BuildTS(200, 0)
	commitTs := types.BuildTS(150, 0)
	stream.dataProcessor.SetTransactionRange(fromTs, toTs)

	// Two rows with distinct composite PKs (1,10) and (2,20), identical x=777, same commit-ts.
	// Before the fix:
	// 1. AtomicBatch keyed on Vecs[3] (x=777) and silently overwrote row 1 with row 2.
	// 2. CDCStatementBuilder mapped x to Vecs[2] (__mo_cpkey_col) instead of Vecs[3] (x).
	rows := [][3]int32{
		{1, 10, 777},
		{2, 20, 777},
	}
	insBat := makeCDCEvolvedCompositePKInsertBatch(t, mp, rows, commitTs)
	delBat := makeCDCEvolvedCompositePKDeleteBatch(t, mp, [][2]int32{{3, 30}}, commitTs)

	err := stream.dataProcessor.ProcessChange(context.Background(), &ChangeData{
		Type:        ChangeTypeTailDone,
		InsertBatch: insBat,
		DeleteBatch: delBat,
	})
	require.NoError(t, err)
	require.NotNil(t, sinker.lastOutput)
	defer sinker.lastOutput.Close()

	require.Equal(t, 2, sinker.lastOutput.insertAtmBatch.RowCount(), "both composite-PK rows must survive despite identical x")
	require.Equal(t, 0, sinker.lastOutput.insertAtmBatch.DuplicateRows())
	require.Equal(t, 1, sinker.lastOutput.deleteAtmBatch.RowCount())

	builder, err := NewCDCStatementBuilder("db1", "t_cpk", tableDef, 4096, false, omitGeneratedContractFor(tableDef))
	require.NoError(t, err)
	require.Equal(t, []int{0, 1, 3}, builder.insertColSrcIdx)

	// Tail INSERT SQL from AtomicBatch must emit both rows with exact x=777 (not __mo_cpkey_col).
	tailSQLs, err := builder.buildAtomicInsertSQL(context.Background(), sinker.lastOutput.insertAtmBatch, fromTs, toTs, nil)
	require.NoError(t, err)
	require.Len(t, tailSQLs, 1)
	require.Equal(
		t,
		"/* [100-0, 200-0) */ INSERT INTO `db1`.`t_cpk` (`a`,`b`,`x`) VALUES (1,10,777),(2,20,777) ON DUPLICATE KEY UPDATE `a`=VALUES(`a`),`b`=VALUES(`b`),`x`=VALUES(`x`);",
		unpaddedSQL(tailSQLs[0]),
	)

	// Snapshot INSERT SQL directly from batch must also project x from Vecs[3].
	snapBat := makeCDCEvolvedCompositePKInsertBatch(t, mp, rows, commitTs)
	defer snapBat.Clean(mp)
	snapSQLs, err := builder.BuildInsertSQL(context.Background(), snapBat, fromTs, toTs, nil)
	require.NoError(t, err)
	require.Len(t, snapSQLs, 1)
	require.Equal(
		t,
		"/* [100-0, 200-0) */ INSERT INTO `db1`.`t_cpk` (`a`,`b`,`x`) VALUES (1,10,777),(2,20,777) ON DUPLICATE KEY UPDATE `a`=VALUES(`a`),`b`=VALUES(`b`),`x`=VALUES(`x`);",
		unpaddedSQL(snapSQLs[0]),
	)

	// Tombstone DELETE SQL must still unpack composite PK (3,30).
	delSQLs, err := builder.BuildDeleteSQL(context.Background(), sinker.lastOutput.deleteAtmBatch, fromTs, toTs)
	require.NoError(t, err)
	require.Len(t, delSQLs, 1)
	require.Equal(
		t,
		"/* [100-0, 200-0) */ DELETE FROM `db1`.`t_cpk` WHERE (`a`,`b`) IN ((3,30));",
		unpaddedSQL(delSQLs[0]),
	)
}

func TestCDCStatementBuilder_HiddenGeneratedAndRowIDProjection(t *testing.T) {
	mp := newBuilderTestMPool(t)

	t.Run("evolved composite PK with omitted generated column and tail column", func(t *testing.T) {
		def := &plan.TableDef{
			Name: "t_gen",
			Cols: []*plan.ColDef{
				{Name: "a", Typ: plan.Type{Id: int32(types.T_int32)}},
				{Name: "b", Typ: plan.Type{Id: int32(types.T_int32)}},
				{Name: catalog.CPrimaryKeyColName, Hidden: true, Typ: plan.Type{Id: int32(types.T_varchar)}},
				{Name: "g", Typ: plan.Type{Id: int32(types.T_geometry)}, GeneratedCol: &plan.GeneratedCol{IsStored: true}},
				{Name: "x", Typ: plan.Type{Id: int32(types.T_int32)}},
				{Name: catalog.Row_ID, Hidden: true, Typ: plan.Type{Id: int32(types.T_Rowid)}},
			},
			Pkey: &plan.PrimaryKeyDef{
				PkeyColName: catalog.CPrimaryKeyColName,
				Names:       []string{"a", "b"},
			},
			Name2ColIndex: map[string]int32{
				"a":                        0,
				"b":                        1,
				catalog.CPrimaryKeyColName: 2,
				"g":                        3,
				"x":                        4,
				catalog.Row_ID:             5,
			},
		}
		// contract.Copy is indexed by visible ordinal: a(0), b(1), g(2=omitted), x(3=copied).
		contract := &CDCTargetGenerationContract{Copy: []bool{true, true, false, true}}
		builder, err := NewCDCStatementBuilder("db1", "t_gen", def, 4096, false, contract)
		require.NoError(t, err)
		require.Equal(t, []int{0, 1, 4}, builder.insertColSrcIdx)

		bat := batch.NewWithSize(6)
		bat.Vecs[0] = vector.NewVec(types.T_int32.ToType(), mp)
		bat.Vecs[1] = vector.NewVec(types.T_int32.ToType(), mp)
		bat.Vecs[2] = vector.NewVec(types.T_varchar.ToType(), mp)
		bat.Vecs[3] = vector.NewVec(types.T_geometry.ToType(), mp) // never decoded!
		bat.Vecs[4] = vector.NewVec(types.T_int32.ToType(), mp)
		bat.Vecs[5] = vector.NewVec(types.T_TS.ToType(), mp)
		t.Cleanup(func() { bat.Clean(mp) })

		packer := types.NewPacker()
		defer packer.Close()
		packer.EncodeInt32(1)
		packer.EncodeInt32(2)
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], int32(1), false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[1], int32(2), false, mp))
		require.NoError(t, vector.AppendBytes(bat.Vecs[2], packer.GetBuf(), false, mp))
		require.NoError(t, vector.AppendBytes(bat.Vecs[3], []byte("POINT(0 0)"), false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[4], int32(42), false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[5], builderFromTS, false, mp))
		bat.SetRowCount(1)

		sqls, err := builder.BuildInsertSQL(context.Background(), bat, builderFromTS, builderToTS, nil)
		require.NoError(t, err)
		require.Len(t, sqls, 1)
		require.Equal(
			t,
			"/* [100-0, 200-0) */ INSERT INTO `db1`.`t_gen` (`a`,`b`,`x`) VALUES (1,2,42) ON DUPLICATE KEY UPDATE `a`=VALUES(`a`),`b`=VALUES(`b`),`x`=VALUES(`x`);",
			unpaddedSQL(sqls[0]),
		)
	})

	t.Run("hidden column preceding visible columns", func(t *testing.T) {
		def := &plan.TableDef{
			Name: "t_hidden_prefix",
			Cols: []*plan.ColDef{
				{Name: "__mo_hidden_meta", Hidden: true, Typ: plan.Type{Id: int32(types.T_varchar)}},
				{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}},
				{Name: "val", Typ: plan.Type{Id: int32(types.T_varchar)}},
				{Name: catalog.Row_ID, Hidden: true, Typ: plan.Type{Id: int32(types.T_Rowid)}},
			},
			Pkey:          &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
			Name2ColIndex: map[string]int32{"__mo_hidden_meta": 0, "id": 1, "val": 2, catalog.Row_ID: 3},
		}
		builder, err := NewCDCStatementBuilder("db1", "t_hidden_prefix", def, 4096, false, omitGeneratedContractFor(def))
		require.NoError(t, err)
		require.Equal(t, []int{1, 2}, builder.insertColSrcIdx)

		bat := batch.NewWithSize(4)
		bat.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), mp)
		bat.Vecs[1] = vector.NewVec(types.T_int32.ToType(), mp)
		bat.Vecs[2] = vector.NewVec(types.T_varchar.ToType(), mp)
		bat.Vecs[3] = vector.NewVec(types.T_TS.ToType(), mp)
		t.Cleanup(func() { bat.Clean(mp) })

		require.NoError(t, vector.AppendBytes(bat.Vecs[0], []byte("secret"), false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[1], int32(7), false, mp))
		require.NoError(t, vector.AppendBytes(bat.Vecs[2], []byte("hello"), false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[3], builderFromTS, false, mp))
		bat.SetRowCount(1)

		sqls, err := builder.BuildInsertSQL(context.Background(), bat, builderFromTS, builderToTS, nil)
		require.NoError(t, err)
		require.Len(t, sqls, 1)
		require.Equal(
			t,
			"/* [100-0, 200-0) */ INSERT INTO `db1`.`t_hidden_prefix` (`id`,`val`) VALUES (7,'hello') ON DUPLICATE KEY UPDATE `id`=VALUES(`id`),`val`=VALUES(`val`);",
			unpaddedSQL(sqls[0]),
		)
	})

	t.Run("non-trailing rowid skipped from batch vector index", func(t *testing.T) {
		def := &plan.TableDef{
			Name: "t_mid_rowid",
			Cols: []*plan.ColDef{
				{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}},
				{Name: catalog.Row_ID, Hidden: true, Typ: plan.Type{Id: int32(types.T_Rowid)}},
				{Name: "val", Typ: plan.Type{Id: int32(types.T_varchar)}},
			},
			Pkey:          &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
			Name2ColIndex: map[string]int32{"id": 0, catalog.Row_ID: 1, "val": 2},
		}
		builder, err := NewCDCStatementBuilder("db1", "t_mid_rowid", def, 4096, false, omitGeneratedContractFor(def))
		require.NoError(t, err)
		require.Equal(t, []int{0, 1}, builder.insertColSrcIdx)
	})
}

func TestTableChangeStream_MissingPKFailClosed(t *testing.T) {
	mp := newBuilderTestMPool(t)
	badDef := &plan.TableDef{
		Name: "t_bad",
		Cols: []*plan.ColDef{
			{Name: "a", Typ: plan.Type{Id: int32(types.T_int32)}},
			{Name: "b", Typ: plan.Type{Id: int32(types.T_int32)}},
			{Name: "x", Typ: plan.Type{Id: int32(types.T_int32)}},
			{Name: catalog.Row_ID, Hidden: true, Typ: plan.Type{Id: int32(types.T_Rowid)}},
		},
		Pkey: &plan.PrimaryKeyDef{
			PkeyColName: catalog.CPrimaryKeyColName,
			Names:       []string{"a", "b"},
		},
	}

	sinker := &mockDataProcessorSinker{mockSinker: &mockSinker{}}
	updater := newMockWatermarkUpdater()
	packerPool := fileservice.NewPool(
		4,
		func() *types.Packer { return types.NewPacker() },
		func(packer *types.Packer) { packer.Reset() },
		func(packer *types.Packer) { packer.Close() },
	)
	stream := NewTableChangeStream(
		nil, nil, mp, packerPool,
		1, "task_bad",
		&DbTableInfo{SourceDbName: "db1", SourceTblName: "t_bad"},
		sinker, updater, badDef,
		false, &sync.Map{}, types.TS{}, types.TS{}, false, 0,
	)
	defer stream.Close()

	require.Error(t, stream.colIdxErr)
	require.False(t, stream.determineRetryable(stream.colIdxErr), "invalid PK column metadata must fail closed non-retryably")

	err := stream.processOneRound(context.Background(), NewCdcActiveRoutine())
	require.ErrorIs(t, err, stream.colIdxErr)

	err = stream.processWithTxn(context.Background(), nil, nil, NewCdcActiveRoutine())
	require.ErrorIs(t, err, stream.colIdxErr)

	// DataProcessor must also fail closed without taking ownership of the batch.
	insBat := makeCDCEvolvedCompositePKInsertBatch(t, mp, [][3]int32{{1, 10, 777}}, builderFromTS)
	cd := &ChangeData{Type: ChangeTypeTailDone, InsertBatch: insBat}
	err = stream.dataProcessor.ProcessChange(context.Background(), cd)
	require.Error(t, err)
	require.NotNil(t, cd.InsertBatch, "failed ProcessChange must leave batch ownership with caller")
	cd.Clean(mp)
}
