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

package table_clone

import (
	"bytes"
	"context"
	"math"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func TestTableCloneOperatorMetadata(t *testing.T) {
	tc := &TableClone{}
	var buf bytes.Buffer

	require.NotPanics(t, func() {
		vm.String(tc, &buf)
	})
	require.Equal(t, "TableClone", buf.String())
	require.NotEqual(t, vm.Top, tc.OpType())
	require.Equal(t, "TableClone", tc.OpType().String())
}

type autoIncrementTestRelation struct {
	engine.Relation
	tableID uint64
	name    string
	def     *plan.TableDef
}

type tableCloneAutoIncrEpochWorkspace struct {
	client.Workspace
	supported bool
}

func (w tableCloneAutoIncrEpochWorkspace) SupportsAutoIncrEpochFence() bool {
	return w.supported
}

func newTableCloneAutoIncrProcess(t *testing.T, supported bool) *process.Process {
	proc := testutil.NewProcess(t)
	ctrl := gomock.NewController(t)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().GetWorkspace().Return(
		tableCloneAutoIncrEpochWorkspace{supported: supported},
	).AnyTimes()
	proc.Base.TxnOperator = txnOp
	return proc
}

func (r *autoIncrementTestRelation) GetTableID(context.Context) uint64 {
	return r.tableID
}

func (r *autoIncrementTestRelation) GetTableDef(context.Context) *plan.TableDef {
	return r.def
}

func (r *autoIncrementTestRelation) GetTableName() string {
	return r.name
}

func TestUpdateDstAutoIncrColumnsReconcilesAllSafeBounds(t *testing.T) {
	tests := []struct {
		name      string
		seeded    bool
		requested uint64
		copiedMax uint64
		srcOffset uint64
		want      uint64
	}{
		{name: "requested offset wins", requested: 99, copiedMax: 40, srcOffset: 50, want: 99},
		{name: "copied maximum wins", requested: 99, copiedMax: 200, srcOffset: 50, want: 200},
		{name: "source allocator wins", requested: 99, copiedMax: 40, srcOffset: 300, want: 300},
		{name: "empty source", want: 0},
		{name: "allocator already initialized by create", seeded: true, requested: 99, copiedMax: 40, srcOffset: 300},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proc := newTableCloneAutoIncrProcess(t, true)
			ctrl := gomock.NewController(t)
			incrSvc := mock_frontend.NewMockAutoIncrementService(ctrl)
			proc.Base.IncrService = incrSvc

			def := &plan.TableDef{
				TblId: 42,
				Cols: []*plan.ColDef{{
					Name: "id",
					Typ:  plan.Type{Id: int32(types.T_uint64), AutoIncr: true},
				}},
				Pkey: &plan.PrimaryKeyDef{PkeyColName: "id"},
			}
			tc := &TableClone{
				Ctx: &TableCloneCtx{
					RequestedAutoIncrOffset: tt.requested,
					SrcAutoIncrMaxValues:    map[string]uint64{"id": tt.copiedMax},
					SrcAutoIncrOffsets:      map[string]uint64{"id": tt.srcOffset},
					MainAutoIncrementSeeded: tt.seeded,
				},
				dstMasterRel: &autoIncrementTestRelation{tableID: def.TblId, def: def},
			}

			if !tt.seeded {
				incrSvc.EXPECT().SetOffset(gomock.Any(), def.TblId, "id", tt.want, gomock.Any())
			}
			require.NoError(t, tc.updateDstAutoIncrColumns(proc.Ctx, proc))
		})
	}
}

func TestUpdateDstAutoIncrColumnsRejectsLegacyTN(t *testing.T) {
	proc := newTableCloneAutoIncrProcess(t, false)
	ctrl := gomock.NewController(t)
	incrSvc := mock_frontend.NewMockAutoIncrementService(ctrl)
	incrSvc.EXPECT().SetOffset(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Times(0)
	proc.Base.IncrService = incrSvc
	tc := &TableClone{
		Ctx: &TableCloneCtx{SrcAutoIncrMaxValues: map[string]uint64{"id": 1}},
	}

	err := tc.updateDstAutoIncrColumns(proc.Ctx, proc)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), err)
}

func TestUpdateDstAutoIncrColumnsKeepsHiddenAllocatorIndependent(t *testing.T) {
	proc := newTableCloneAutoIncrProcess(t, true)
	ctrl := gomock.NewController(t)
	incrSvc := mock_frontend.NewMockAutoIncrementService(ctrl)
	proc.Base.IncrService = incrSvc

	def := &plan.TableDef{
		TblId: 42,
		Cols: []*plan.ColDef{
			{Name: "id", Typ: plan.Type{Id: int32(types.T_uint64), AutoIncr: true}},
			{Name: "__mo_fake_pk_col", Hidden: true, Typ: plan.Type{Id: int32(types.T_uint64), AutoIncr: true}},
		},
		Pkey: &plan.PrimaryKeyDef{PkeyColName: "id"},
	}
	tc := &TableClone{
		Ctx: &TableCloneCtx{
			RequestedAutoIncrOffset: 999,
			SrcAutoIncrMaxValues:    map[string]uint64{"id": 40},
			SrcAutoIncrOffsets: map[string]uint64{
				"id":               50,
				"__mo_fake_pk_col": 40,
			},
		},
		dstMasterRel: &autoIncrementTestRelation{tableID: def.TblId, def: def},
	}

	gomock.InOrder(
		incrSvc.EXPECT().SetOffset(gomock.Any(), def.TblId, "id", uint64(999), gomock.Any()),
		incrSvc.EXPECT().SetOffset(gomock.Any(), def.TblId, "__mo_fake_pk_col", uint64(40), gomock.Any()),
	)
	require.NoError(t, tc.updateDstAutoIncrColumns(proc.Ctx, proc))
}

func TestUpdateDstAutoIncrColumnsReconcilesClonedIndexAllocator(t *testing.T) {
	proc := newTableCloneAutoIncrProcess(t, true)
	ctrl := gomock.NewController(t)
	incrSvc := mock_frontend.NewMockAutoIncrementService(ctrl)
	proc.Base.IncrService = incrSvc

	const indexTableName = "__mo_index_fulltext_target"
	def := &plan.TableDef{
		TblId: 84,
		Name:  indexTableName,
		Cols: []*plan.ColDef{{
			Name:   "__mo_fake_pk_col",
			Hidden: true,
			Typ:    plan.Type{Id: int32(types.T_uint64), AutoIncr: true},
		}},
		Pkey: &plan.PrimaryKeyDef{PkeyColName: "__mo_fake_pk_col"},
	}
	tc := &TableClone{
		Ctx: &TableCloneCtx{
			IndexAutoIncrStates: map[string]AutoIncrementState{
				"ftidx.": {
					MaxValues: map[string]uint64{"__mo_fake_pk_col": 120},
					Offsets:   map[string]uint64{"__mo_fake_pk_col": 200},
				},
				"p0.ftidx.": {
					MaxValues: map[string]uint64{"__mo_fake_pk_col": 300},
					Offsets:   map[string]uint64{"__mo_fake_pk_col": 250},
				},
				"p1.ftidx.": {
					MaxValues: map[string]uint64{"__mo_fake_pk_col": 350},
					Offsets:   map[string]uint64{"__mo_fake_pk_col": 400},
				},
			},
		},
		dstIdxRel: map[string]engine.Relation{
			"ftidx.":    &autoIncrementTestRelation{tableID: 84, name: def.Name, def: def},
			"p0.ftidx.": &autoIncrementTestRelation{tableID: 85, name: def.Name, def: def},
			"p1.ftidx.": &autoIncrementTestRelation{tableID: 86, name: def.Name, def: def},
		},
	}

	incrSvc.EXPECT().SetOffset(gomock.Any(), uint64(84), "__mo_fake_pk_col", uint64(200), gomock.Any())
	incrSvc.EXPECT().SetOffset(gomock.Any(), uint64(85), "__mo_fake_pk_col", uint64(300), gomock.Any())
	incrSvc.EXPECT().SetOffset(gomock.Any(), uint64(86), "__mo_fake_pk_col", uint64(400), gomock.Any())
	require.NoError(t, tc.updateDstAutoIncrColumns(proc.Ctx, proc))
}

func TestUpdateDstAutoIncrColumnsRejectsOutOfRangeOffset(t *testing.T) {
	tests := []struct {
		name    string
		oid     types.T
		value   uint64
		wantErr bool
	}{
		{name: "uint8 maximum", oid: types.T_uint8, value: math.MaxUint8},
		{name: "uint8 overflow", oid: types.T_uint8, value: math.MaxUint8 + 1, wantErr: true},
		{name: "int8 maximum", oid: types.T_int8, value: math.MaxInt8},
		{name: "int8 overflow", oid: types.T_int8, value: math.MaxInt8 + 1, wantErr: true},
		{name: "uint64 maximum", oid: types.T_uint64, value: math.MaxUint64},
		{name: "int64 maximum", oid: types.T_int64, value: math.MaxInt64},
		{name: "int64 overflow", oid: types.T_int64, value: uint64(math.MaxInt64) + 1, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proc := newTableCloneAutoIncrProcess(t, true)
			ctrl := gomock.NewController(t)
			incrSvc := mock_frontend.NewMockAutoIncrementService(ctrl)
			proc.Base.IncrService = incrSvc
			def := &plan.TableDef{
				TblId: 42,
				Cols: []*plan.ColDef{{
					Name: "id",
					Typ:  plan.Type{Id: int32(tt.oid), AutoIncr: true},
				}},
				Pkey: &plan.PrimaryKeyDef{PkeyColName: "id"},
			}
			tc := &TableClone{
				Ctx: &TableCloneCtx{
					RequestedAutoIncrOffset: tt.value,
					SrcAutoIncrMaxValues:    map[string]uint64{"id": 0},
				},
				dstMasterRel: &autoIncrementTestRelation{tableID: def.TblId, def: def},
			}

			if !tt.wantErr {
				incrSvc.EXPECT().SetOffset(
					gomock.Any(), def.TblId, "id", tt.value, gomock.Any(),
				).DoAndReturn(func(context.Context, uint64, string, uint64, client.TxnOperator) error {
					return nil
				})
			}

			err := tc.updateDstAutoIncrColumns(proc.Ctx, proc)
			if tt.wantErr {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrOutOfRange), err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

type cloneTestMetaReader struct {
	engine.Reader
	def *plan.TableDef
}

func (r *cloneTestMetaReader) GetTableDef() *plan.TableDef {
	return r.def
}

type cloneTestOpaqueReader struct {
	engine.Reader
}

func TestTableCloneBinaryPrefixCompatibility(t *testing.T) {
	const (
		legacyParams = `{"prefix_lengths":"b:4"}`
		v1Params     = `{"binary_prefix_encoding":"bytes_v1","prefix_lengths":"b:4"}`
		badParams    = `{"binary_prefix_encoding":"bytes_v99","prefix_lengths":"b:4"}`
	)
	makeTableDef := func(name string, flag uint64, indexes ...*plan.IndexDef) *plan.TableDef {
		return &plan.TableDef{
			Name:        name,
			TableType:   catalog.SystemOrdinaryRel,
			FeatureFlag: flag,
			Cols: []*plan.ColDef{
				{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}},
				{Name: "b", Typ: plan.Type{Id: int32(types.T_varbinary), Width: 40}},
			},
			Indexes: indexes,
		}
	}
	makeHiddenDef := func(name string, keyOID types.T) *plan.TableDef {
		return &plan.TableDef{
			Name:      name,
			TableType: catalog.SystemIndexRel,
			Cols: []*plan.ColDef{
				{Name: catalog.IndexTableIndexColName, Typ: plan.Type{Id: int32(keyOID), Width: 10}},
			},
		}
	}
	assertPreflightAndCallError := func(t *testing.T, tc *TableClone, proc *process.Process, wantSubstr string) {
		t.Helper()
		// Exercise the Prepare preflight guard directly and verify Call rejects before any copy loop runs.
		err := tc.validateCloneIndexCompatibility(proc.Ctx)
		require.ErrorContains(t, err, wantSubstr)
		var callErr error
		require.NotPanics(t, func() {
			_, callErr = tc.Call(proc)
		})
		require.ErrorContains(t, callErr, wantSubstr)
	}

	t.Run("empty_ctx_noop", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		tc := &TableClone{Ctx: &TableCloneCtx{}}
		require.NoError(t, tc.validateCloneIndexCompatibility(proc.Ctx))
		_, err := tc.Call(proc)
		require.NoError(t, err)
	})

	t.Run("matching_legacy_v1_and_non_regular_ok", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		srcDef := makeTableDef("src", 0,
			&plan.IndexDef{IndexName: "uq_leg", Unique: true, IndexAlgoParams: legacyParams},
			&plan.IndexDef{IndexName: "idx_v1", IndexAlgoParams: v1Params},
			&plan.IndexDef{IndexName: "idx_rtree", IndexAlgo: "rtree"},
			&plan.IndexDef{IndexName: "idx_ivf", IndexAlgo: "ivfflat", IndexAlgoTableType: "metadata"},
		)
		dstDef := makeTableDef("dst", 0,
			nil,
			&plan.IndexDef{IndexName: "uq_leg", Unique: true, IndexAlgoParams: legacyParams},
			&plan.IndexDef{IndexName: "idx_v1", IndexAlgoParams: v1Params},
		)
		tc := &TableClone{
			Ctx:          &TableCloneCtx{SrcCtx: proc.Ctx, SrcTblDef: srcDef},
			dstMasterRel: &autoIncrementTestRelation{name: "dst", def: dstDef},
			srcRel:       map[string]engine.Relation{"p0": &autoIncrementTestRelation{name: "src", def: srcDef}},
			dstRel:       map[string]engine.Relation{"p0": &autoIncrementTestRelation{name: "dst", def: dstDef}},
			srcIdxReader: map[string]engine.Reader{
				"uq_leg.":          &cloneTestMetaReader{def: makeHiddenDef("__mo_index_unique_leg_src", types.T_binary)},
				"idx_v1.":          &cloneTestMetaReader{def: makeHiddenDef("__mo_index_secondary_v1_src", types.T_varbinary)},
				"idx_rtree.":       &cloneTestOpaqueReader{},
				"idx_ivf.metadata": &cloneTestOpaqueReader{},
			},
			dstIdxRel: map[string]engine.Relation{
				"uq_leg.":          &autoIncrementTestRelation{name: "__mo_index_unique_leg_dst", def: makeHiddenDef("__mo_index_unique_leg_dst", types.T_binary)},
				"idx_v1.":          &autoIncrementTestRelation{name: "__mo_index_secondary_v1_dst", def: makeHiddenDef("__mo_index_secondary_v1_dst", types.T_varbinary)},
				"idx_rtree.":       &autoIncrementTestRelation{name: "__mo_index_rtree_dst"},
				"idx_ivf.metadata": &autoIncrementTestRelation{name: "__mo_index_ivf_dst"},
			},
		}
		require.NoError(t, tc.validateCloneIndexCompatibility(proc.Ctx))

		// Partitioned logical master metadata-only check + physical child partition endpoints.
		partMasterSrc := makeTableDef("src_part", features.Partitioned,
			&plan.IndexDef{IndexName: "uq_leg", Unique: true, IndexAlgoParams: legacyParams},
			&plan.IndexDef{IndexName: "idx_v1", IndexAlgoParams: v1Params},
		)
		partMasterDst := makeTableDef("dst_part", features.Partitioned,
			&plan.IndexDef{IndexName: "uq_leg", Unique: true, IndexAlgoParams: legacyParams},
			&plan.IndexDef{IndexName: "idx_v1", IndexAlgoParams: v1Params},
		)
		partChildSrc := makeTableDef("%!%p0%!%src_part", features.Partition,
			&plan.IndexDef{IndexName: "uq_leg", Unique: true, IndexAlgoParams: legacyParams},
			&plan.IndexDef{IndexName: "idx_v1", IndexAlgoParams: v1Params},
		)
		partChildDst := makeTableDef("%!%p0%!%dst_part", features.Partition,
			&plan.IndexDef{IndexName: "uq_leg", Unique: true, IndexAlgoParams: legacyParams},
			&plan.IndexDef{IndexName: "idx_v1", IndexAlgoParams: v1Params},
		)
		tcPart := &TableClone{
			Ctx:          &TableCloneCtx{SrcCtx: proc.Ctx, SrcTblDef: partMasterSrc},
			dstMasterRel: &autoIncrementTestRelation{name: "dst_part", def: partMasterDst},
			srcRel:       map[string]engine.Relation{"p0": &autoIncrementTestRelation{name: partChildSrc.Name, def: partChildSrc}},
			dstRel:       map[string]engine.Relation{"p0": &autoIncrementTestRelation{name: partChildDst.Name, def: partChildDst}},
			srcIdxReader: map[string]engine.Reader{
				"p0.uq_leg.": &cloneTestMetaReader{def: makeHiddenDef("__mo_index_unique_p0_src", types.T_binary)},
				"p0.idx_v1.": &cloneTestMetaReader{def: makeHiddenDef("__mo_index_secondary_p0_src", types.T_varbinary)},
			},
			dstIdxRel: map[string]engine.Relation{
				"p0.uq_leg.": &autoIncrementTestRelation{name: "__mo_index_unique_p0_dst", def: makeHiddenDef("__mo_index_unique_p0_dst", types.T_binary)},
				"p0.idx_v1.": &autoIncrementTestRelation{name: "__mo_index_secondary_p0_dst", def: makeHiddenDef("__mo_index_secondary_p0_dst", types.T_varbinary)},
			},
		}
		require.NoError(t, tcPart.validateCloneIndexCompatibility(proc.Ctx))
	})

	t.Run("direct_hidden_index_oid_match_and_mismatch", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		srcBin := makeHiddenDef("__mo_index_unique_src", types.T_binary)
		dstBin := makeHiddenDef("__mo_index_unique_dst", types.T_binary)
		dstVar := makeHiddenDef("__mo_index_unique_dst_var", types.T_varbinary)

		okTC := &TableClone{
			Ctx:          &TableCloneCtx{SrcCtx: proc.Ctx, SrcTblDef: srcBin},
			dstMasterRel: &autoIncrementTestRelation{name: dstBin.Name, def: dstBin},
		}
		require.NoError(t, okTC.validateCloneIndexCompatibility(proc.Ctx))
		_, err := okTC.Call(proc)
		require.NoError(t, err)

		// Non-regular SystemIndexRel (e.g. fulltext) without __mo_index_idx_col compares Cols[0].
		ftSrc := &plan.TableDef{
			Name:      "__mo_index_fulltext_src",
			TableType: catalog.SystemIndexRel,
			Cols:      []*plan.ColDef{{Name: "word", Typ: plan.Type{Id: int32(types.T_varchar)}}},
		}
		ftDst := &plan.TableDef{
			Name:      "__mo_index_fulltext_dst",
			TableType: catalog.SystemIndexRel,
			Cols:      []*plan.ColDef{{Name: "word", Typ: plan.Type{Id: int32(types.T_varchar)}}},
		}
		require.NoError(t, (&TableClone{
			Ctx:          &TableCloneCtx{SrcCtx: proc.Ctx, SrcTblDef: ftSrc},
			dstMasterRel: &autoIncrementTestRelation{name: ftDst.Name, def: ftDst},
		}).validateCloneIndexCompatibility(proc.Ctx))

		badTC := &TableClone{
			Ctx:          &TableCloneCtx{SrcCtx: proc.Ctx, SrcTblDef: srcBin},
			dstMasterRel: &autoIncrementTestRelation{name: dstVar.Name, def: dstVar},
		}
		assertPreflightAndCallError(t, badTC, proc, "key column type mismatch")

		// Direct hidden-index clone fails closed on nil TableDef, non-index table type, or missing key column.
		assertPreflightAndCallError(t, &TableClone{
			Ctx:          &TableCloneCtx{SrcCtx: proc.Ctx, SrcTblDef: srcBin},
			dstMasterRel: &autoIncrementTestRelation{name: dstBin.Name, def: nil},
		}, proc, "metadata is missing")

		assertPreflightAndCallError(t, &TableClone{
			Ctx:          &TableCloneCtx{SrcCtx: proc.Ctx, SrcTblDef: srcBin},
			dstMasterRel: &autoIncrementTestRelation{name: "not_index", def: makeTableDef("not_index", 0)},
		}, proc, "table type mismatch")

		emptyHidden := &plan.TableDef{Name: "__mo_index_unique_empty", TableType: catalog.SystemIndexRel}
		assertPreflightAndCallError(t, &TableClone{
			Ctx:          &TableCloneCtx{SrcCtx: proc.Ctx, SrcTblDef: srcBin},
			dstMasterRel: &autoIncrementTestRelation{name: emptyHidden.Name, def: emptyHidden},
		}, proc, "key column metadata is missing")

		wrongColHidden := &plan.TableDef{
			Name:      "__mo_index_unique_wrong_col",
			TableType: catalog.SystemIndexRel,
			Cols:      []*plan.ColDef{{Name: catalog.IndexTablePrimaryColName, Typ: plan.Type{Id: int32(types.T_int32)}}},
		}
		assertPreflightAndCallError(t, &TableClone{
			Ctx:          &TableCloneCtx{SrcCtx: proc.Ctx, SrcTblDef: srcBin},
			dstMasterRel: &autoIncrementTestRelation{name: wrongColHidden.Name, def: wrongColHidden},
		}, proc, "key column metadata is missing")
	})

	t.Run("encoding_mismatch_rejected_master_and_partition", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		srcLeg := makeTableDef("src", 0, &plan.IndexDef{IndexName: "uq_b", Unique: true, IndexAlgoParams: legacyParams})
		dstV1 := makeTableDef("dst", 0, &plan.IndexDef{IndexName: "uq_b", Unique: true, IndexAlgoParams: v1Params})

		// Legacy source -> bytes_v1 destination at master root.
		tcMaster := &TableClone{
			Ctx:          &TableCloneCtx{SrcCtx: proc.Ctx, SrcTblDef: srcLeg},
			dstMasterRel: &autoIncrementTestRelation{name: "dst", def: dstV1},
		}
		assertPreflightAndCallError(t, tcMaster, proc, "binary prefix encoding mismatch")

		// bytes_v1 source -> legacy destination on partition relation.
		tcPart := &TableClone{
			Ctx:          &TableCloneCtx{SrcCtx: proc.Ctx, SrcTblDef: makeTableDef("src", features.Partitioned)},
			dstMasterRel: &autoIncrementTestRelation{name: "dst", def: makeTableDef("dst", features.Partitioned)},
			srcRel:       map[string]engine.Relation{"p0": &autoIncrementTestRelation{name: "src_p0", def: dstV1}},
			dstRel:       map[string]engine.Relation{"p0": &autoIncrementTestRelation{name: "dst_p0", def: srcLeg}},
		}
		assertPreflightAndCallError(t, tcPart, proc, "binary prefix encoding mismatch")
	})

	t.Run("unknown_encoding_and_missing_targets_rejected", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		srcBad := makeTableDef("src", 0, &plan.IndexDef{IndexName: "uq_b", Unique: true, IndexAlgoParams: badParams})
		dstV1 := makeTableDef("dst", 0, &plan.IndexDef{IndexName: "uq_b", Unique: true, IndexAlgoParams: v1Params})

		assertPreflightAndCallError(t, &TableClone{
			Ctx:          &TableCloneCtx{SrcCtx: proc.Ctx, SrcTblDef: srcBad},
			dstMasterRel: &autoIncrementTestRelation{name: "dst", def: dstV1},
		}, proc, "unsupported binary prefix encoding")

		assertPreflightAndCallError(t, &TableClone{
			Ctx:          &TableCloneCtx{SrcCtx: proc.Ctx, SrcTblDef: dstV1},
			dstMasterRel: &autoIncrementTestRelation{name: "dst", def: srcBad},
		}, proc, "unsupported binary prefix encoding")

		assertPreflightAndCallError(t, &TableClone{
			Ctx:          &TableCloneCtx{SrcCtx: proc.Ctx, SrcTblDef: dstV1},
			dstMasterRel: &autoIncrementTestRelation{name: "dst", def: makeTableDef("dst", 0)},
		}, proc, "missing index")

		assertPreflightAndCallError(t, &TableClone{
			Ctx:    &TableCloneCtx{SrcCtx: proc.Ctx, SrcTblDef: makeTableDef("src", features.Partitioned)},
			srcRel: map[string]engine.Relation{"p0": &autoIncrementTestRelation{name: "src_p0", def: dstV1}},
			dstRel: map[string]engine.Relation{},
		}, proc, "missing")
	})

	t.Run("missing_physical_endpoints_and_metadata_rejected_before_copy", func(t *testing.T) {
		for _, tcCase := range []struct {
			name      string
			flag      uint64
			idxMapKey string
		}{
			{name: "non_partitioned", flag: 0, idxMapKey: "uq_b."},
			{name: "partitioned", flag: features.Partitioned, idxMapKey: "p0.uq_b."},
		} {
			t.Run(tcCase.name, func(t *testing.T) {
				proc := testutil.NewProcess(t)
				srcDef := makeTableDef("src", tcCase.flag, &plan.IndexDef{IndexName: "uq_b", Unique: true, IndexAlgoParams: legacyParams})
				dstDef := makeTableDef("dst", tcCase.flag, &plan.IndexDef{IndexName: "uq_b", Unique: true, IndexAlgoParams: legacyParams})
				baseTC := func(srcIdx map[string]engine.Reader, dstIdx map[string]engine.Relation) *TableClone {
					return &TableClone{
						Ctx:          &TableCloneCtx{SrcCtx: proc.Ctx, SrcTblDef: srcDef},
						dstMasterRel: &autoIncrementTestRelation{name: "dst", def: dstDef},
						srcRel:       map[string]engine.Relation{"p0": &autoIncrementTestRelation{name: "src", def: srcDef}},
						dstRel:       map[string]engine.Relation{"p0": &autoIncrementTestRelation{name: "dst", def: dstDef}},
						// Include a base-table srcReader so any bypass of the guard before copy would panic immediately.
						srcReader:    map[string]engine.Reader{"p0": &cloneTestOpaqueReader{}},
						srcIdxReader: srcIdx,
						dstIdxRel:    dstIdx,
					}
				}

				// 1. Both physical maps empty -> rejected (cannot skip physical OID check).
				assertPreflightAndCallError(t, baseTC(nil, nil), proc, "reader is missing")

				// 2. Source physical reader present, destination physical relation absent -> rejected before copy.
				assertPreflightAndCallError(t, baseTC(
					map[string]engine.Reader{tcCase.idxMapKey: &cloneTestMetaReader{def: makeHiddenDef("__mo_index_unique_src", types.T_binary)}},
					map[string]engine.Relation{},
				), proc, "relation is missing")

				// 3. Source physical reader lacks TableDef accessor -> rejected before copy.
				assertPreflightAndCallError(t, baseTC(
					map[string]engine.Reader{tcCase.idxMapKey: &cloneTestOpaqueReader{}},
					map[string]engine.Relation{tcCase.idxMapKey: &autoIncrementTestRelation{name: "__mo_index_unique_dst", def: makeHiddenDef("__mo_index_unique_dst", types.T_binary)}},
				), proc, "lacks table metadata")

				// 4. Both physical endpoints present, source reader returns nil TableDef -> rejected before copy.
				assertPreflightAndCallError(t, baseTC(
					map[string]engine.Reader{tcCase.idxMapKey: &cloneTestMetaReader{def: nil}},
					map[string]engine.Relation{tcCase.idxMapKey: &autoIncrementTestRelation{name: "__mo_index_unique_dst", def: makeHiddenDef("__mo_index_unique_dst", types.T_binary)}},
				), proc, "table metadata is missing")

				// 5. Both physical endpoints present, destination relation returns nil TableDef -> rejected before copy.
				assertPreflightAndCallError(t, baseTC(
					map[string]engine.Reader{tcCase.idxMapKey: &cloneTestMetaReader{def: makeHiddenDef("__mo_index_unique_src", types.T_binary)}},
					map[string]engine.Relation{tcCase.idxMapKey: &autoIncrementTestRelation{name: "__mo_index_unique_dst", def: nil}},
				), proc, "table metadata is missing")

				// 6. Both physical endpoints present, hidden TableDef missing key column -> rejected before copy.
				assertPreflightAndCallError(t, baseTC(
					map[string]engine.Reader{tcCase.idxMapKey: &cloneTestMetaReader{def: makeHiddenDef("__mo_index_unique_src", types.T_binary)}},
					map[string]engine.Relation{tcCase.idxMapKey: &autoIncrementTestRelation{name: "__mo_index_unique_dst", def: &plan.TableDef{Name: "__mo_index_unique_dst", TableType: catalog.SystemIndexRel}}},
				), proc, "key column metadata is missing")
			})
		}

		// Partition/source relation nil, nil TableDef, orphan srcReader, and orphan/nil srcIdxReader entries fail closed.
		proc := testutil.NewProcess(t)
		assertPreflightAndCallError(t, &TableClone{
			Ctx:    &TableCloneCtx{SrcCtx: proc.Ctx},
			srcRel: map[string]engine.Relation{"p0": nil},
		}, proc, "source partition \"p0\" is missing")

		assertPreflightAndCallError(t, &TableClone{
			Ctx:    &TableCloneCtx{SrcCtx: proc.Ctx},
			srcRel: map[string]engine.Relation{"p0": &autoIncrementTestRelation{name: "src_p0", def: nil}},
			dstRel: map[string]engine.Relation{"p0": &autoIncrementTestRelation{name: "dst_p0", def: makeTableDef("dst_p0", 0)}},
		}, proc, "table metadata is missing")

		assertPreflightAndCallError(t, &TableClone{
			Ctx:       &TableCloneCtx{SrcCtx: proc.Ctx},
			srcReader: map[string]engine.Reader{"p0": &cloneTestOpaqueReader{}},
			dstRel:    map[string]engine.Relation{},
		}, proc, "destination partition \"p0\" is missing")

		assertPreflightAndCallError(t, &TableClone{
			Ctx:          &TableCloneCtx{SrcCtx: proc.Ctx},
			srcIdxReader: map[string]engine.Reader{"idx_ivf.metadata": nil},
			dstIdxRel:    map[string]engine.Relation{"idx_ivf.metadata": &autoIncrementTestRelation{name: "dst"}},
		}, proc, "reader is missing")

		assertPreflightAndCallError(t, &TableClone{
			Ctx:          &TableCloneCtx{SrcCtx: proc.Ctx},
			srcIdxReader: map[string]engine.Reader{"idx_ivf.metadata": &cloneTestOpaqueReader{}},
			dstIdxRel:    map[string]engine.Relation{},
		}, proc, "relation is missing")
	})

	t.Run("hidden_index_reader_oid_mismatch_rejected", func(t *testing.T) {
		for _, tcCase := range []struct {
			name      string
			flag      uint64
			idxMapKey string
		}{
			{name: "non_partitioned", flag: 0, idxMapKey: "uq_b."},
			{name: "partitioned", flag: features.Partitioned, idxMapKey: "p0.uq_b."},
		} {
			t.Run(tcCase.name, func(t *testing.T) {
				proc := testutil.NewProcess(t)
				srcDef := makeTableDef("src", tcCase.flag, &plan.IndexDef{IndexName: "uq_b", Unique: true, IndexAlgoParams: legacyParams})
				dstDef := makeTableDef("dst", tcCase.flag, &plan.IndexDef{IndexName: "uq_b", Unique: true, IndexAlgoParams: legacyParams})
				tc := &TableClone{
					Ctx:          &TableCloneCtx{SrcCtx: proc.Ctx, SrcTblDef: srcDef},
					dstMasterRel: &autoIncrementTestRelation{name: "dst", def: dstDef},
					srcRel:       map[string]engine.Relation{"p0": &autoIncrementTestRelation{name: "src", def: srcDef}},
					dstRel:       map[string]engine.Relation{"p0": &autoIncrementTestRelation{name: "dst", def: dstDef}},
					srcIdxReader: map[string]engine.Reader{
						tcCase.idxMapKey: &cloneTestMetaReader{def: makeHiddenDef("__mo_index_unique_src", types.T_binary)},
					},
					dstIdxRel: map[string]engine.Relation{
						tcCase.idxMapKey: &autoIncrementTestRelation{name: "__mo_index_unique_dst", def: makeHiddenDef("__mo_index_unique_dst", types.T_varbinary)},
					},
				}
				assertPreflightAndCallError(t, tc, proc, "key column type mismatch")
			})
		}
	})

	t.Run("system_bootstrap_hidden_index_ordinary_rel_allowed_with_matching_key_oid", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		srcTableDef := makeTableDef(catalog.MO_TABLES, 0, &plan.IndexDef{
			IndexName:      "idx_rel_logical_id",
			Unique:         true,
			IndexTableName: catalog.MO_TABLES_LOGICAL_ID_INDEX_TABLE_NAME,
		})
		dstTableDef := makeTableDef(catalog.MO_TABLES, 0, &plan.IndexDef{
			IndexName:      "idx_rel_logical_id",
			Unique:         true,
			IndexTableName: "__mo_index_unique_cloned_logical_id",
		})
		bootstrapSrcIdx := &plan.TableDef{
			DbId:      catalog.MO_CATALOG_ID,
			DbName:    catalog.MO_CATALOG,
			TblId:     catalog.MO_TABLES_LOGICAL_ID_INDEX_ID,
			Name:      catalog.MO_TABLES_LOGICAL_ID_INDEX_TABLE_NAME,
			TableType: catalog.SystemOrdinaryRel,
			Cols: []*plan.ColDef{
				{Name: catalog.IndexTableIndexColName, Typ: plan.Type{Id: int32(types.T_uint64)}},
			},
		}
		clonedDstIdx := &plan.TableDef{
			DbId:      9001,
			DbName:    "cloned_catalog",
			TblId:     9002,
			Name:      "__mo_index_unique_cloned_logical_id",
			TableType: catalog.SystemIndexRel,
			Cols: []*plan.ColDef{
				{Name: catalog.IndexTableIndexColName, Typ: plan.Type{Id: int32(types.T_uint64)}},
			},
		}
		makeClone := func(srcIdx, dstIdx *plan.TableDef) *TableClone {
			return &TableClone{
				Ctx:          &TableCloneCtx{SrcCtx: proc.Ctx, SrcTblDef: srcTableDef},
				dstMasterRel: &autoIncrementTestRelation{name: dstTableDef.Name, def: dstTableDef},
				srcRel:       map[string]engine.Relation{"p0": &autoIncrementTestRelation{name: srcTableDef.Name, def: srcTableDef}},
				dstRel:       map[string]engine.Relation{"p0": &autoIncrementTestRelation{name: dstTableDef.Name, def: dstTableDef}},
				srcIdxReader: map[string]engine.Reader{"idx_rel_logical_id.": &cloneTestMetaReader{def: srcIdx}},
				dstIdxRel:    map[string]engine.Relation{"idx_rel_logical_id.": &autoIncrementTestRelation{name: dstIdx.Name, def: dstIdx}},
			}
		}

		// Bootstrapped mo_catalog.__mo_index_unique_mo_tables_logical_id ("r") -> cloned ("i") with matching key OID succeeds.
		require.NoError(t, makeClone(bootstrapSrcIdx, clonedDstIdx).validateCloneIndexCompatibility(proc.Ctx))

		// Key OID mismatch on the bootstrap system index still fails closed.
		wrongOIDDstIdx := &plan.TableDef{
			DbId:      9001,
			DbName:    "cloned_catalog",
			TblId:     9002,
			Name:      "__mo_index_unique_cloned_logical_id",
			TableType: catalog.SystemIndexRel,
			Cols: []*plan.ColDef{
				{Name: catalog.IndexTableIndexColName, Typ: plan.Type{Id: int32(types.T_int64)}},
			},
		}
		assertPreflightAndCallError(t, makeClone(bootstrapSrcIdx, wrongOIDDstIdx), proc, "key column type mismatch")

		// Same exact bootstrap name in a non-catalog DB or with non-system DbId/TblId fails closed on source.
		for _, tcBadSrc := range []struct {
			name   string
			dbID   uint64
			dbName string
			tblID  uint64
			tName  string
		}{
			{
				name:   "same_name_user_db",
				dbID:   9001,
				dbName: "user_db",
				tblID:  90001,
				tName:  catalog.MO_TABLES_LOGICAL_ID_INDEX_TABLE_NAME,
			},
			{
				name:   "same_name_wrong_db_id",
				dbID:   99,
				dbName: catalog.MO_CATALOG,
				tblID:  catalog.MO_TABLES_LOGICAL_ID_INDEX_ID,
				tName:  catalog.MO_TABLES_LOGICAL_ID_INDEX_TABLE_NAME,
			},
			{
				name:   "same_name_wrong_tbl_id",
				dbID:   catalog.MO_CATALOG_ID,
				dbName: catalog.MO_CATALOG,
				tblID:  90001,
				tName:  catalog.MO_TABLES_LOGICAL_ID_INDEX_TABLE_NAME,
			},
			{
				name:   "non_system_ordinary_name",
				dbID:   9001,
				dbName: "user_db",
				tblID:  90001,
				tName:  "__mo_index_unique_user_ordinary",
			},
			{
				name:   "non_index_system_table",
				dbID:   catalog.MO_CATALOG_ID,
				dbName: catalog.MO_CATALOG,
				tblID:  catalog.MO_TABLES_ID,
				tName:  catalog.MO_TABLES,
			},
		} {
			t.Run("src_"+tcBadSrc.name, func(t *testing.T) {
				badSrc := &plan.TableDef{
					DbId:      tcBadSrc.dbID,
					DbName:    tcBadSrc.dbName,
					TblId:     tcBadSrc.tblID,
					Name:      tcBadSrc.tName,
					TableType: catalog.SystemOrdinaryRel,
					Cols: []*plan.ColDef{
						{Name: catalog.IndexTableIndexColName, Typ: plan.Type{Id: int32(types.T_uint64)}},
					},
				}
				assertPreflightAndCallError(t, makeClone(badSrc, clonedDstIdx), proc, "table type mismatch")
			})
		}

		// Destination hidden index must always be SystemIndexRel ("i"): ordinary relkind fails closed even with matching name/IDs.
		for _, badDst := range []*plan.TableDef{
			{
				DbId:      9001,
				DbName:    "user_db",
				TblId:     90002,
				Name:      catalog.MO_TABLES_LOGICAL_ID_INDEX_TABLE_NAME,
				TableType: catalog.SystemOrdinaryRel,
				Cols: []*plan.ColDef{
					{Name: catalog.IndexTableIndexColName, Typ: plan.Type{Id: int32(types.T_uint64)}},
				},
			},
			{
				DbId:      catalog.MO_CATALOG_ID,
				DbName:    catalog.MO_CATALOG,
				TblId:     catalog.MO_TABLES_LOGICAL_ID_INDEX_ID,
				Name:      catalog.MO_TABLES_LOGICAL_ID_INDEX_TABLE_NAME,
				TableType: catalog.SystemOrdinaryRel,
				Cols: []*plan.ColDef{
					{Name: catalog.IndexTableIndexColName, Typ: plan.Type{Id: int32(types.T_uint64)}},
				},
			},
		} {
			assertPreflightAndCallError(t, makeClone(clonedDstIdx, badDst), proc, "table type mismatch")
		}
	})
}
