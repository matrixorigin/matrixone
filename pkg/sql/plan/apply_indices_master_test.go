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

package plan

import (
	"bytes"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func newMasterIndexTestScan(t *testing.T) (*QueryBuilder, *planpb.Node, *planpb.IndexDef) {
	t.Helper()
	compCtx := NewEmptyCompilerContext(testutil.NewPlanProcess(t))
	compCtx.isDml = true
	compCtx.objects["__mo_master_idx"] = &planpb.ObjectRef{SchemaName: "test", ObjName: "__mo_master_idx"}
	compCtx.tables["__mo_master_idx"] = &planpb.TableDef{
		Name: "__mo_master_idx",
		Cols: []*planpb.ColDef{
			{Name: catalog.IndexTableIndexColName, Typ: planpb.Type{Id: int32(types.T_varchar)}, Seqnum: 0},
			{Name: catalog.IndexTablePrimaryColName, Typ: planpb.Type{Id: int32(types.T_int64)}, Seqnum: 1},
		},
		Name2ColIndex: map[string]int32{
			catalog.IndexTableIndexColName:   0,
			catalog.IndexTablePrimaryColName: 1,
		},
	}

	builder := NewQueryBuilder(planpb.Query_SELECT, compCtx, false, true)
	ctx := NewBindContext(builder, nil)
	baseTag := builder.genNewBindTag()
	baseDef := &planpb.TableDef{
		Name: "t",
		Cols: []*planpb.ColDef{
			{Name: "id", Typ: planpb.Type{Id: int32(types.T_int64)}, Seqnum: 0},
			{Name: "a", Typ: planpb.Type{Id: int32(types.T_varchar)}, Seqnum: 17},
		},
		Name2ColIndex: map[string]int32{"id": 0, "a": 1},
		Pkey:          &planpb.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
	}
	scan := &planpb.Node{
		NodeType:    planpb.Node_TABLE_SCAN,
		ObjRef:      &planpb.ObjectRef{SchemaName: "test", ObjName: "t"},
		TableDef:    baseDef,
		BindingTags: []int32{baseTag},
	}
	builder.appendNode(scan, ctx)
	return builder, scan, &planpb.IndexDef{
		IndexName:      "idx_master",
		IndexAlgo:      catalog.MOIndexMasterAlgo.ToString(),
		IndexTableName: "__mo_master_idx",
		Parts:          []string{"a"},
		TableExist:     true,
	}
}

func masterIndexTestColumn(scan *planpb.Node) *planpb.Expr {
	return GetColExpr(scan.TableDef.Cols[1].Typ, scan.BindingTags[0], 1)
}

func TestMasterIndexPaginationIsAppliedOnce(t *testing.T) {
	builder, scan, index := newMasterIndexTestScan(t)
	mp := builder.compCtx.GetProcess().Mp()
	scan.FilterList = []*planpb.Expr{mustBindFunction(t, builder.GetContext(), "in", []*planpb.Expr{
		masterIndexTestColumn(scan),
		MakePlan2StringVecExprWithType(mp, "same", "other"),
	})}
	scan.Limit = makePlan2Uint64ConstExprWithType(10)
	scan.Offset = makePlan2Uint64ConstExprWithType(5)
	outerID := builder.applyIndicesForFiltersUsingMasterIndex(scan.NodeId, scan, index)

	outer := builder.qry.Nodes[outerID]
	require.Equal(t, planpb.Node_INDEX, outer.JoinType)
	require.Equal(t, uint64(10), outer.Limit.GetLit().GetU64Val())
	require.Equal(t, uint64(5), outer.Offset.GetLit().GetU64Val())

	inner := builder.qry.Nodes[outer.Children[1]]
	require.Equal(t, uint64(15), inner.Limit.GetLit().GetU64Val(), "inner index path must fetch LIMIT+OFFSET candidates")
	require.Nil(t, inner.Offset, "the user-visible OFFSET must only be consumed by the outer result")
	require.Equal(t, "prefix_in", inner.FilterList[0].GetF().Func.ObjName)
	prefixValues := inner.FilterList[0].GetF().Args[1].GetVec()
	require.Equal(t, int32(2), prefixValues.GetLen(), "LiteralVec.Len must be the logical element count")
	require.True(t, prefixValues.GetIsSerialized())
	require.Nil(t, scan.Limit)
	require.Nil(t, scan.Offset)
}

// Consumer bounds use the first and last needles, so the payload must be
// published in ascending order even when the input list arrives unsorted.
func TestMasterIndexPublishesSortedPrefixPayload(t *testing.T) {
	builder, scan, index := newMasterIndexTestScan(t)
	mp := builder.compCtx.GetProcess().Mp()
	scan.FilterList = []*planpb.Expr{mustBindFunction(t, builder.GetContext(), "in", []*planpb.Expr{
		masterIndexTestColumn(scan),
		MakePlan2StringVecExprWithType(mp, "z", "m", "a"),
	})}

	outerID := builder.applyIndicesForFiltersUsingMasterIndex(scan.NodeId, scan, index)
	outer := builder.qry.Nodes[outerID]
	require.Nil(t, outer.Limit)
	inner := builder.qry.Nodes[outer.Children[1]]
	require.Nil(t, inner.Limit)
	checkMasterIndexTestPrefixes(t, inner, []string{"a", "m", "z"})
}

// The rows in a flat vector model a materialized SQL list. Null positions are
// separate from string values so that "" is exercised as an actual needle.
func masterIndexTestInVector(t *testing.T, builder *QueryBuilder, scan *planpb.Node, values []string, nullRows []int, constNull bool) *planpb.Expr {
	t.Helper()
	mp := builder.compCtx.GetProcess().Mp()
	typ := types.T_varchar.ToType()
	var input *vector.Vector
	if constNull {
		input = vector.NewConstNull(typ, len(values), mp)
		defer input.Free(mp)
	} else {
		input = vector.NewVec(typ, mp)
		defer input.Free(mp)
		for _, value := range values {
			require.NoError(t, vector.AppendBytes(input, []byte(value), false, mp))
		}
		for _, row := range nullRows {
			input.SetNull(uint64(row))
		}
	}
	data, err := input.MarshalBinary()
	require.NoError(t, err)
	rhs := &planpb.Expr{
		Typ: makePlan2Type(&typ),
		Expr: &planpb.Expr_Vec{Vec: &planpb.LiteralVec{
			Len:  int32(input.Length()),
			Data: data,
		}},
	}
	return mustBindFunction(t, builder.GetContext(), "in", []*planpb.Expr{masterIndexTestColumn(scan), rhs})
}

func checkMasterIndexTestPrefixes(t *testing.T, scan *planpb.Node, want []string) {
	t.Helper()
	require.Equal(t, planpb.Node_TABLE_SCAN, scan.NodeType)
	require.Equal(t, "__mo_master_idx", scan.ObjRef.ObjName)
	require.Len(t, scan.FilterList, 1)
	call := scan.FilterList[0].GetF()
	require.NotNil(t, call)
	require.Equal(t, "prefix_in", call.Func.ObjName)
	require.Len(t, call.Args, 2)
	rhs := call.Args[1]
	require.Equal(t, int32(types.T_tuple), rhs.Typ.Id)
	payload := rhs.GetVec()
	require.NotNil(t, payload)
	require.True(t, payload.GetIsSerialized())

	got := vector.NewVec(types.T_any.ToType(), nil)
	defer got.Free(nil)
	require.NoError(t, got.UnmarshalBinary(payload.Data))
	require.Equal(t, types.T_varchar, got.GetType().Oid)
	require.True(t, got.GetSorted())
	require.False(t, got.HasNull())
	require.Equal(t, int32(got.Length()), payload.GetLen())
	require.Equal(t, len(want), got.Length(), "SQL NULL must not add an encoded lookup prefix")

	// Build full keys with the low-level tuple packer, independently of the
	// planner's vector encoder. Neither a NULL key nor another column matches.
	nullKey := types.NewPacker()
	defer nullKey.Close()
	nullKey.EncodeStringType([]byte("17"))
	nullKey.EncodeNull()
	nullKey.EncodeInt64(1)
	valueKey := types.NewPacker()
	defer valueKey.Close()
	otherColumn := types.NewPacker()
	defer otherColumn.Close()
	for i, value := range want {
		prefix := got.GetBytesAt(i)
		tuple, err := types.Unpack(prefix)
		require.NoError(t, err)
		require.Len(t, tuple, 2)
		require.Equal(t, []byte("17"), tuple[0], "use the column sequence number")
		member, ok := tuple[1].([]byte)
		require.True(t, ok, "the member must be a string component, even when empty")
		require.Equal(t, value, string(member))
		if i > 0 {
			require.Less(t, bytes.Compare(got.GetBytesAt(i-1), prefix), 0)
		}

		valueKey.Reset()
		valueKey.EncodeStringType([]byte("17"))
		valueKey.EncodeStringType([]byte(value))
		valueKey.EncodeInt64(2)
		require.True(t, bytes.HasPrefix(valueKey.Bytes(), prefix))
		require.False(t, bytes.HasPrefix(nullKey.Bytes(), prefix))

		otherColumn.Reset()
		otherColumn.EncodeStringType([]byte("1"))
		otherColumn.EncodeStringType([]byte(value))
		otherColumn.EncodeInt64(2)
		require.False(t, bytes.HasPrefix(otherColumn.Bytes(), prefix))
	}
}

func TestMasterIndexInPublishesOnlyNonNullMembers(t *testing.T) {
	for _, tc := range []struct {
		name     string
		values   []string
		nullRows []int
		want     []string
		offset   uint64
	}{
		{name: "one true member", values: []string{"a", ""}, nullRows: []int{1}, want: []string{"a"}},
		{
			name:   "mixed unordered duplicate and empty",
			values: []string{"", "z", "", "", "a", "z"}, nullRows: []int{0, 3},
			want: []string{"", "a", "z"}, offset: 1,
		},
		{
			name:   "non-null control",
			values: []string{"z", "", "a", "z"},
			want:   []string{"", "a", "z"}, offset: 1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			builder, scan, index := newMasterIndexTestScan(t)
			filter := masterIndexTestInVector(t, builder, scan, tc.values, tc.nullRows, false)
			original := DeepCopyExpr(filter)
			scan.FilterList = []*planpb.Expr{filter}
			scan.Limit = makePlan2Uint64ConstExprWithType(1)
			if tc.offset > 0 {
				scan.Offset = makePlan2Uint64ConstExprWithType(tc.offset)
			}

			root := builder.applyIndicesForFiltersUsingMasterIndex(scan.NodeId, scan, index)
			outer := builder.qry.Nodes[root]
			require.Equal(t, planpb.Node_INDEX, outer.JoinType)
			require.Len(t, outer.Children, 2)
			require.Equal(t, scan.NodeId, outer.Children[0])
			require.Nil(t, scan.Limit)
			require.Nil(t, scan.Offset)
			require.Equal(t, []*planpb.Expr{original}, scan.FilterList)
			require.Equal(t, uint64(1), outer.Limit.GetLit().GetU64Val())
			if tc.offset == 0 {
				require.Nil(t, outer.Offset)
			} else {
				require.Equal(t, tc.offset, outer.Offset.GetLit().GetU64Val())
			}

			inner := builder.qry.Nodes[outer.Children[1]]
			require.Equal(t, uint64(1)+tc.offset, inner.Limit.GetLit().GetU64Val())
			require.Nil(t, inner.Offset)
			checkMasterIndexTestPrefixes(t, inner, tc.want)
		})
	}
}

func TestMasterIndexInFallsBackWithoutUsableMembers(t *testing.T) {
	for _, tc := range []struct {
		name           string
		values         []string
		nullRows       []int
		constNull      bool
		priorCandidate bool
		invalidRHS     *planpb.Expr
	}{
		{name: "flat all null", values: make([]string, 2), nullRows: []int{0, 1}},
		{name: "const null after prior candidate", values: make([]string, 3), constNull: true, priorCandidate: true},
		{name: "zero length"},
		{
			name: "damaged vector", values: []string{"a"},
			invalidRHS: &planpb.Expr{
				Typ:  makePlan2Type(&varcharType),
				Expr: &planpb.Expr_Vec{Vec: &planpb.LiteralVec{Len: 1, Data: []byte{0xff}}},
			},
		},
		{
			name: "structured list", values: []string{"a"},
			invalidRHS: &planpb.Expr{
				Typ: makePlan2Type(&varcharType),
				Expr: &planpb.Expr_List{List: &planpb.ExprList{List: []*planpb.Expr{
					makePlan2StringConstExprWithType("a"),
				}}},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			builder, scan, index := newMasterIndexTestScan(t)
			filter := masterIndexTestInVector(t, builder, scan, tc.values, tc.nullRows, tc.constNull)
			if tc.invalidRHS != nil {
				filter.GetF().Args[1] = tc.invalidRHS
			}
			if tc.priorCandidate {
				scan.FilterList = []*planpb.Expr{mustBindFunction(t, builder.GetContext(), "=", []*planpb.Expr{
					masterIndexTestColumn(scan), makePlan2StringConstExprWithType("a"),
				})}
			}
			scan.FilterList = append(scan.FilterList, filter)
			originalFilters := DeepCopyExprList(scan.FilterList)
			limit, offset := makePlan2Uint64ConstExprWithType(1), makePlan2Uint64ConstExprWithType(1)
			scan.Limit, scan.Offset = limit, offset

			root := builder.applyIndicesForFiltersUsingMasterIndex(scan.NodeId, scan, index)
			require.Equal(t, scan.NodeId, root)
			// Only nodes reachable from the returned root take effect.
			require.Empty(t, builder.qry.Nodes[root].Children)
			require.Equal(t, originalFilters, scan.FilterList)
			require.Same(t, limit, scan.Limit)
			require.Same(t, offset, scan.Offset)
			if tc.priorCandidate {
				require.Greater(t, len(builder.qry.Nodes), 1, "the preceding filter built a candidate before fallback")
			}
		})
	}
}
