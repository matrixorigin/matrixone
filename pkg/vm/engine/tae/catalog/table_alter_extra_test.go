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

package catalog

import (
	"testing"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/txn/txnbase"
	"github.com/stretchr/testify/require"
)

func TestAlterTablePreservesSchemaExtra(t *testing.T) {
	cat := MockCatalog(nil)
	defer cat.Close()
	txnMgr := txnbase.NewTxnManager(MockTxnStoreFactory(cat), MockTxnFactory(cat), types.NewMockHLCClock(1))
	txnMgr.Start(t.Context())
	defer txnMgr.Stop()
	create, err := txnMgr.StartTxn(nil)
	require.NoError(t, err)
	db, err := create.CreateDatabase("db", "", "")
	require.NoError(t, err)
	schema := MockSchema(2, 0)
	schema.FromPublication = true
	schema.Extra = &api.SchemaExtra{
		NextColSeqnum: 17, DroppedAttrs: []string{"dropped"}, ColumnChanged: true, OldName: "old",
		MinOsizeQuailifed: 2, MaxObjOnerun: 3, MaxOsizeMergedObj: 4, Hints: []api.MergeHint{1},
		MinCnMergeSize: 5, BlockMaxRows: 6, ObjectMaxBlocks: 7, FeatureFlag: features.SchemaEvolved,
		IndexTables: []uint64{89, 90}, ParentTableID: 88, FromPublication: true,
		AutoIncrOffset: 11, AutoIncrEpoch: 12, Checks: []*plan.CheckDef{{Name: "chk", OriginSql: "true"}},
		DefaultCharset: uint32(types.CharsetUTF8MB4Bin), AutoIdCache: 19, KeyFormat: 1, CollationVersion: 1,
	}
	rel, err := db.CreateRelation(schema)
	require.NoError(t, err)
	require.NoError(t, create.Commit(t.Context()))

	tbl := rel.(*mockTableHandle).entry
	change, err := txnMgr.StartTxn(nil)
	require.NoError(t, err)
	isNew, altered, err := tbl.AlterTable(t.Context(), change, api.NewUpdateCommentReq(tbl.GetDB().GetID(), tbl.GetID(), "new comment"))
	require.NoError(t, err)
	require.True(t, isNew)
	require.Equal(t, "new comment", altered.Comment)
	want := proto.Clone(schema.Extra).(*api.SchemaExtra)
	want.ColumnChanged = false
	want.DroppedAttrs = nil
	want.OldName = ""
	require.True(t, proto.Equal(want, altered.Extra), "want %s, got %s", want, altered.Extra)
	require.Nil(t, altered.Extra.DroppedAttrs)
	require.True(t, schema.Extra.ColumnChanged)
	require.Equal(t, []string{"dropped"}, schema.Extra.DroppedAttrs)
	require.NotSame(t, schema.Extra.Checks[0], altered.Extra.Checks[0])
	require.NoError(t, change.Commit(t.Context()))
}

func TestSchemaColumnReadSpecCache(t *testing.T) {
	schema := MockSchema(2, 0)
	require.Nil(t, schema.ColumnReadSpec())

	schema.Extra.FeatureFlag = features.SchemaEvolved
	original := schema.ColumnReadSpec()
	require.NotNil(t, original)
	require.Same(t, original, schema.ColumnReadSpec())
	require.Equal(t, uint16(1), schema.MaxSeqnum())

	clone := schema.Clone()
	cloneSpec := clone.ColumnReadSpec()
	require.NotSame(t, original, cloneSpec)
	require.Same(t, cloneSpec, clone.ColumnReadSpec())

	add := api.NewAddColumnDefReq(0, 0, &plan.ColDef{
		Name: "extra", Seqnum: clone.Extra.NextColSeqnum,
		Typ: types.T_bool.ToType().PlanType(), Default: &plan.Default{NullAbility: true},
	}, int32(len(clone.ColDefs)-1))
	require.NoError(t, clone.ApplyAlterTable(add))
	updated := clone.ColumnReadSpec()
	require.NotSame(t, cloneSpec, updated)
	require.Same(t, updated, clone.ColumnReadSpec())
	require.NoError(t, updated.ValidateMissingColumn(2))
	require.Equal(t, uint16(2), clone.MaxSeqnum())
	require.Error(t, original.ValidateMissingColumn(2))
	require.Same(t, original, schema.ColumnReadSpec())
}

func TestInstantAddCatalogAdmission(t *testing.T) {
	typ := types.T_int32.ToType().PlanType()
	for _, tc := range []struct {
		name    string
		colName string
		seq     uint32
		pos     int32
		def     *plan.Default
		notNull bool
		want    uint16
	}{
		{name: "implicit NULL", colName: "tail", seq: 2, pos: 2},
		{name: "explicit NULL", colName: "tail", seq: 2, pos: 2, def: &plan.Default{
			NullAbility: true, Expr: &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}}},
		}},
		{name: "wrong sequence", colName: "tail", seq: 3, pos: 2, want: moerr.ErrTxnNeedRetryWithDefChanged},
		{name: "non-tail position", colName: "tail", seq: 2, pos: 1, want: moerr.ErrNotSupported},
		{name: "not nullable default", colName: "tail", seq: 2, pos: 2, def: &plan.Default{}, want: moerr.ErrNotSupported},
		{name: "not null flag", colName: "tail", seq: 2, pos: 2, notNull: true, want: moerr.ErrNotSupported},
		{name: "non-NULL default", colName: "tail", seq: 2, pos: 2, def: &plan.Default{
			NullAbility: true, Expr: &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{}}},
		}, want: moerr.ErrNotSupported},
		{name: "duplicate column", colName: "MOCK_0", seq: 2, pos: 2, want: moerr.ErrInvalidInput},
	} {
		t.Run(tc.name, func(t *testing.T) {
			schema := MockSchema(2, 0)
			col := &plan.ColDef{Name: tc.colName, Seqnum: tc.seq, Typ: typ, Default: tc.def, NotNull: tc.notNull}
			err := schema.ApplyAlterTable(api.NewAddColumnDefReq(0, 0, col, tc.pos))
			if tc.want != 0 {
				require.True(t, moerr.IsMoErrCode(err, tc.want), "%v", err)
				require.Equal(t, -1, schema.GetColIdx("tail"))
				require.Equal(t, uint32(2), schema.Extra.NextColSeqnum)
				require.False(t, features.IsSchemaEvolved(schema.Extra.FeatureFlag))
				return
			}
			require.NoError(t, err)
			require.Equal(t, uint16(2), schema.GetSeqnum("tail"))
			require.True(t, schema.ColDefs[2].NullAbility)
			require.Equal(t, uint32(3), schema.Extra.NextColSeqnum)
			require.True(t, features.IsSchemaEvolved(schema.Extra.FeatureFlag))
			legacy := api.NewAddColumnReq(0, 0, "legacy", typ, -1)
			require.True(t, moerr.IsMoErrCode(schema.ApplyAlterTable(legacy), moerr.ErrNotSupported))
		})
	}
	legacy := MockSchema(2, 0)
	require.NoError(t, legacy.ApplyAlterTable(api.NewAddColumnReq(0, 0, "legacy", typ, -1)))
	require.False(t, features.IsSchemaEvolved(legacy.Extra.FeatureFlag))
}
