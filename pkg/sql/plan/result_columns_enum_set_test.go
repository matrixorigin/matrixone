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

package plan

import (
	"testing"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestEnumSetResultMetadata(t *testing.T) {
	for _, tc := range []struct {
		name string
		sql  string
		want []types.T
	}{
		{"direct", "select e, s, v from enum_order_t", []types.T{types.T_enum, types.T_uint64, types.T_any}},
		{"output alignment", "select v, s as x, e as y, s from enum_order_t", []types.T{types.T_any, types.T_uint64, types.T_enum, types.T_uint64}},
		{"empty", "select e, s from enum_order_t where false", []types.T{types.T_enum, types.T_uint64}},
		{"distinct", "select distinct e, s from enum_order_t", []types.T{types.T_enum, types.T_uint64}},
		{"group keys", "select e, s from enum_order_t group by e, s", []types.T{types.T_enum, types.T_uint64}},
		{"primary key group", "select e, s from enum_order_t group by id", []types.T{types.T_enum, types.T_uint64}},
		{"derived primary key group", "select e, s from (select e, s from enum_order_t group by id) d", []types.T{types.T_enum, types.T_uint64}},
		{"grouped field union", "select e, s from (select e, s from enum_order_t group by id) d union all select e,s from enum_order_t", []types.T{types.T_any, types.T_any}},
		{"ordered limit", "select e, s from enum_order_t order by id limit 2", []types.T{types.T_enum, types.T_uint64}},
		{"derived limit", "select s, e from (select e, s from enum_order_t limit 2) d", []types.T{types.T_uint64, types.T_enum}},
		{"cte", "with c as (select e, s from enum_order_t) select s, e from c", []types.T{types.T_uint64, types.T_enum}},
		{"outer join", "select b.s, a.e from enum_order_t a left join enum_order_t b on a.id=b.id", []types.T{types.T_uint64, types.T_enum}},
		{"string expressions", "select concat(e), cast(s as char), coalesce(e, v) from enum_order_t", []types.T{types.T_any, types.T_any, types.T_any}},
		{"derived expression", "select e, s from (select concat(e) as e, cast(s as char) as s from enum_order_t limit 2) d", []types.T{types.T_any, types.T_any}},
		{"union", "select e, s from enum_order_t union all select e, s from enum_order_t", []types.T{types.T_any, types.T_any}},
		{"derived union", "select e, s from (select e, s from enum_order_t union select e, s from enum_order_t) d", []types.T{types.T_any, types.T_any}},
		// These expressions do not retain a declared field identity. Their
		// MySQL expression/phase-specific presentation is a separate contract.
		{"aggregates", "select min(e), max(s) from enum_order_t", []types.T{types.T_any, types.T_any}},
		{"windows", "select min(e) over (), max(s) over () from enum_order_t", []types.T{types.T_any, types.T_any}},
		{"scalar", "select (select e from enum_order_t limit 1)", []types.T{types.T_any}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := newEnumSetResultMock(t)
			p, err := runOneStmt(mock, t, tc.sql)
			require.NoError(t, err)
			snapshot := proto.Clone(p)
			cols := GetResultColumnsFromPlan(p)
			require.Len(t, cols, len(tc.want))
			hasDeclared := false
			for i, want := range tc.want {
				if want == types.T_any {
					require.Nil(t, cols[i].EnumSetResultType)
					continue
				}
				hasDeclared = true
				source := cols[i].EnumSetResultType
				require.NotNil(t, source)
				require.Equal(t, int32(want), source.Id)
				require.NotEmpty(t, source.Enumvalues)
				require.Equal(t, int32(types.T_varchar), cols[i].Typ.Id, "execution still produces labels")
				copy := DeepCopyColDef(cols[i])
				require.Equal(t, source, copy.EnumSetResultType)
				require.NotSame(t, source, copy.EnumSetResultType)
				copy.EnumSetResultType.Enumvalues = "changed"
				require.NotEqual(t, source.Enumvalues, copy.EnumSetResultType.Enumvalues)
			}
			require.Equal(t, hasDeclared, len(p.GetQuery().EnumSetResultTypes) > 0, "no sidecar for ordinary results")
			cloned := GetResultColumnsFromPlan(DeepCopyPlan(p))
			require.Len(t, cloned, len(cols))
			for i := range cols {
				require.Equal(t, cols[i].Typ, cloned[i].Typ)
				require.Equal(t, cols[i].EnumSetResultType, cloned[i].EnumSetResultType)
			}
			data, err := p.Marshal()
			require.NoError(t, err)
			var decoded pb.Plan
			require.NoError(t, decoded.Unmarshal(data))
			require.Equal(t, cols, GetResultColumnsFromPlan(&decoded))
			require.True(t, proto.Equal(snapshot, p), "metadata extraction must not mutate the cached plan")
		})
	}
}

func newEnumSetResultMock(t *testing.T) *MockOptimizer {
	mock := newMySQLSpecialOrderMock(t)
	mock.ctxt.tables["enum_order_t"].Cols[0].Typ.NotNullable = true
	mock.ctxt.tables["enum_order_t"].Pkey = &pb.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}}
	mock.ctxt.SetSqlModeOverride("ONLY_FULL_GROUP_BY")
	return mock
}

func TestEnumSetResultMetadataDoesNotRestoreSchemaSource(t *testing.T) {
	mock := newEnumSetResultMock(t)
	stmts, err := mysql.Parse(t.Context(), "select e,s from enum_order_t group by id", 1)
	require.NoError(t, err)
	defer stmts[0].Free()
	builder := NewQueryBuilder(pb.Query_SELECT, &mock.ctxt, false, true)
	ctx := NewBindContext(builder, nil)
	_, err = builder.bindSelect(stmts[0].(*tree.Select), ctx, true)
	require.NoError(t, err)
	for i := range 2 {
		provenance := ctx.outputColumnProvenanceForProject(int32(i))
		require.Equal(t, ProvenanceNone, provenance.State)
		require.Nil(t, provenance.Source)
		require.NotNil(t, provenance.EnumSetResultType)
		require.Nil(t, mysqlSpecialTypeFromProvenance(provenance), "schema must not consume result-only identity")
	}
	ctx.clearOutputColumnProvenance()
	require.Nil(t, enumSetResultTypeFromProvenance(ctx.outputColumnProvenanceForProject(0)), "UNION terminates field identity")
}

func TestProtoP305ResultColumnOriginAndMultipleKey(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	mock.ctxt.objects["c_p3_meta_5"] = &pb.ObjectRef{SchemaName: "tpch", Obj: 9010, ObjName: "c_p3_meta_5"}
	mock.ctxt.tables["c_p3_meta_5"] = &pb.TableDef{
		TblId:        9010,
		DbName:       "tpch",
		Name:         "c_p3_meta_5",
		OriginalName: "c_p3_meta_5",
		Cols: []*pb.ColDef{
			{Name: "n", OriginName: "n", NotNull: true, Typ: pb.Type{Id: int32(types.T_uint32), NotNullable: true}},
			{Name: "b", OriginName: "b", Typ: pb.Type{Id: int32(types.T_varbinary), Width: 6, Charset: uint32(types.CharsetBinary)}},
			{Name: "e", OriginName: "e", Typ: pb.Type{Id: int32(types.T_enum), Enumvalues: "yes,no", EnumCollation: uint32(types.CharsetUTF8MB4Bin)}},
			{Name: "u", OriginName: "u", Typ: pb.Type{Id: int32(types.T_int32)}},
			{Name: "p1", OriginName: "p1", Typ: pb.Type{Id: int32(types.T_int32)}},
			{Name: "p2", OriginName: "p2", Typ: pb.Type{Id: int32(types.T_int32)}},
		},
		Indexes: []*pb.IndexDef{
			{IndexName: "p3_idx", Parts: []string{"n"}, Unique: false},
			{IndexName: "uq_u", Parts: []string{"u"}, Unique: true},
			{IndexName: "uq_pair", Parts: []string{"p1", "p2"}, Unique: true},
		},
	}

	p, err := runOneStmt(mock, t,
		"SELECT a.n AS number_alias, a.b AS binary_alias, a.e AS enum_alias, a.u, a.p1, a.p2 FROM c_p3_meta_5 AS a WHERE 1 = 0")
	require.NoError(t, err)

	cols := GetResultColumnsFromPlan(p)
	require.Len(t, cols, 6)

	// number_alias: indexed non-unique column gets MultipleKey and alias/origin metadata
	require.Equal(t, "number_alias", cols[0].Name)
	require.Equal(t, "a", cols[0].TblName)
	require.Equal(t, "c_p3_meta_5", cols[0].OriginTblName)
	require.Equal(t, "n", cols[0].OriginName)
	require.True(t, cols[0].MultipleKey)
	require.False(t, cols[0].Unique)
	require.False(t, cols[0].Primary)
	require.True(t, cols[0].NotNull)

	// binary_alias: VARBINARY keeps origin metadata and no key flags
	require.Equal(t, "binary_alias", cols[1].Name)
	require.Equal(t, "a", cols[1].TblName)
	require.Equal(t, "c_p3_meta_5", cols[1].OriginTblName)
	require.Equal(t, "b", cols[1].OriginName)
	require.False(t, cols[1].MultipleKey)

	// enum_alias: ENUM display wrapper must preserve table alias, orgtable, orgname, and utf8mb4_bin collation
	require.Equal(t, "enum_alias", cols[2].Name)
	require.Equal(t, "a", cols[2].TblName)
	require.Equal(t, "c_p3_meta_5", cols[2].OriginTblName)
	require.Equal(t, "e", cols[2].OriginName)
	require.NotNil(t, cols[2].EnumSetResultType)
	require.Equal(t, int32(types.T_enum), cols[2].EnumSetResultType.Id)
	require.Equal(t, uint32(types.CharsetUTF8MB4Bin), cols[2].Typ.Charset)

	// single-column UNIQUE sets Unique, not MultipleKey
	require.True(t, cols[3].Unique)
	require.False(t, cols[3].MultipleKey)

	// leading column of composite UNIQUE sets MultipleKey, not Unique; trailing column sets neither
	require.False(t, cols[4].Unique)
	require.True(t, cols[4].MultipleKey)
	require.False(t, cols[5].Unique)
	require.False(t, cols[5].MultipleKey)

	// DeepCopyColDef and protobuf wire round-trip preserve MultipleKey
	copied := DeepCopyColDef(cols[0])
	require.True(t, copied.MultipleKey)
	wire, err := cols[0].Marshal()
	require.NoError(t, err)
	var restored pb.ColDef
	require.NoError(t, restored.Unmarshal(wire))
	require.True(t, restored.MultipleKey)

	// Framed 3-argument ENUM display wrapper must also preserve table alias and origin metadata
	framed, encoding, err := types.EncodeEnumMembers([]string{"a,b", "c"})
	require.NoError(t, err)
	mock.ctxt.objects["c_p3_framed_enum"] = &pb.ObjectRef{SchemaName: "tpch", Obj: 9011, ObjName: "c_p3_framed_enum"}
	mock.ctxt.tables["c_p3_framed_enum"] = &pb.TableDef{
		TblId:        9011,
		DbName:       "tpch",
		Name:         "c_p3_framed_enum",
		OriginalName: "c_p3_framed_enum",
		Cols: []*pb.ColDef{
			{Name: "id", OriginName: "id", Primary: true, NotNull: true, Typ: pb.Type{Id: int32(types.T_uint64), NotNullable: true}},
			{Name: "fe", OriginName: "fe", Typ: pb.Type{Id: int32(types.T_enum), Enumvalues: framed, Charset: encoding, EnumCollation: uint32(types.CharsetUTF8MB4Bin)}},
		},
		Pkey: &pb.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
	}
	framedPlan, err := runOneStmt(mock, t, "SELECT f.fe AS framed_alias FROM c_p3_framed_enum AS f WHERE 1 = 0")
	require.NoError(t, err)
	framedCols := GetResultColumnsFromPlan(framedPlan)
	require.Len(t, framedCols, 1)
	require.Equal(t, "f", framedCols[0].TblName)
	require.Equal(t, "c_p3_framed_enum", framedCols[0].OriginTblName)
	require.Equal(t, "fe", framedCols[0].OriginName)
	require.NotNil(t, framedCols[0].EnumSetResultType)
	require.Equal(t, uint32(types.CharsetUTF8MB4Bin), framedCols[0].Typ.Charset)

	// Explicit cast_index_to_set_value on a non-SET column must not inherit source origin or key flags
	nonSetExpr := &pb.Expr{
		Typ: pb.Type{Id: int32(types.T_varchar)},
		Expr: &pb.Expr_F{F: &pb.Function{
			Func: &pb.ObjectRef{ObjName: moSetCastIndexToValueFun},
			Args: []*pb.Expr{
				{Typ: pb.Type{Id: int32(types.T_varchar)}, Expr: &pb.Expr_Lit{Lit: &pb.Literal{Value: &pb.Literal_Sval{Sval: "a,b"}}}},
				{Typ: pb.Type{Id: int32(types.T_uint64), NotNullable: true}, Expr: &pb.Expr_Col{Col: &pb.ColRef{ColPos: 0, Name: "id"}}},
			},
		}},
	}
	require.Nil(t, resultColumnDirectColRef(nonSetExpr))
}

func TestResultColumnSourceMultipleKeyIgnoresHiddenAliasParts(t *testing.T) {
	require.Nil(t, resultColumnDirectColRef(nil))

	tableDef := &pb.TableDef{
		DbName: "tpch",
		Name:   "mk",
		Cols: []*pb.ColDef{
			{Name: "id", Typ: pb.Type{Id: int32(types.T_int32), NotNullable: true}},
			{Name: "a", Typ: pb.Type{Id: int32(types.T_int32)}},
			{Name: "b", Typ: pb.Type{Id: int32(types.T_int32)}},
		},
		Pkey: &pb.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
		Indexes: []*pb.IndexDef{
			nil,
			{IndexName: "empty"},
			// An index made only of hidden alias parts has no logical column.
			{IndexName: "alias_only", Parts: []string{catalog.CreateAlias("a")}},
			// Regular secondary indexes append the hidden primary-key alias;
			// the logical leading column is still a.
			{IndexName: "k_a", Parts: []string{"a", catalog.CreateAlias("id")}},
			// A unique key whose only logical part is b is single-column unique.
			{IndexName: "uq_b", Unique: true, Parts: []string{"b", catalog.CreateAlias("id")}},
		},
	}

	a := resultColumnSourceFromTableDef(tableDef, 1)
	require.NotNil(t, a)
	require.True(t, a.multipleKey)
	require.False(t, a.unique)

	b := resultColumnSourceFromTableDef(tableDef, 2)
	require.NotNil(t, b)
	require.True(t, b.unique)
	require.False(t, b.multipleKey)

	id := resultColumnSourceFromTableDef(tableDef, 0)
	require.NotNil(t, id)
	require.True(t, id.primary)
	require.False(t, id.multipleKey)

	tableDef.Indexes = tableDef.Indexes[:3]
	a = resultColumnSourceFromTableDef(tableDef, 1)
	require.NotNil(t, a)
	require.False(t, a.multipleKey, "hidden alias parts never mark a column as a key")
}
