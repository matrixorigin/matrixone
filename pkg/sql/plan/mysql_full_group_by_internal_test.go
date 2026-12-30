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
	"context"
	"strconv"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	pbplan "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func TestOnlyFullGroupByCompositePrimaryKeyDependency(t *testing.T) {
	intType := pbplan.Type{Id: int32(types.T_int64)}
	builder := &QueryBuilder{
		qry: &pbplan.Query{
			Nodes: []*pbplan.Node{
				{
					NodeType: pbplan.Node_TABLE_SCAN,
					TableDef: &pbplan.TableDef{
						Cols: []*pbplan.ColDef{
							{Name: "tenant_id", Typ: intType},
							{Name: "id", Typ: intType},
						},
						Pkey: &pbplan.PrimaryKeyDef{
							// MatrixOne stores a composite key in a hidden column while
							// Names retains the user-visible key columns.
							Cols:        []uint64{2},
							PkeyColName: catalog.CPrimaryKeyColName,
							Names:       []string{"tenant_id", "id"},
						},
					},
				},
			},
		},
	}
	binding := NewBinding(1, 0, "", "composite_pk", 0, []string{"tenant_id", "id"}, nil, nil, false, nil)
	ctx := &BindContext{groups: []*pbplan.Expr{
		{Expr: &pbplan.Expr_Col{Col: &pbplan.ColRef{RelPos: binding.tag, ColPos: 0}}},
		{Expr: &pbplan.Expr_Col{Col: &pbplan.ColRef{RelPos: binding.tag, ColPos: 1}}},
	}, groupingFlag: []bool{true, true}}

	require.True(t, builder.groupByIncludesPrimaryKey(ctx, binding))
	ctx.groupingFlag[1] = false
	require.False(t, builder.groupByIncludesPrimaryKey(ctx, binding))
	ctx.groupingFlag[1] = true
	ctx.groups = ctx.groups[:1]
	ctx.groupingFlag = ctx.groupingFlag[:1]
	require.False(t, builder.groupByIncludesPrimaryKey(ctx, binding))
}

func TestOnlyFullGroupByUsesStructuredBoundColumns(t *testing.T) {
	intType := pbplan.Type{Id: int32(types.T_int64)}
	builder := &QueryBuilder{
		qry: &pbplan.Query{Nodes: []*pbplan.Node{
			{NodeType: pbplan.Node_TABLE_SCAN, TableDef: &pbplan.TableDef{
				Cols: []*pbplan.ColDef{
					{Name: "customer.account", Typ: intType},
					{Name: "unsafe", Typ: intType},
				},
				Pkey: &pbplan.PrimaryKeyDef{
					PkeyColName: "customer.account",
					Names:       []string{"customer.account"},
				},
			}},
			{TableDef: &pbplan.TableDef{}},
		}},
	}
	binding := NewBinding(1, 0, "", "t", 0, []string{"customer.account", "unsafe"}, nil, nil, false, nil)
	unsafeBinding := NewBinding(2, 1, "", "u", 0, []string{"unsafe"}, nil, nil, false, nil)
	ctx := &BindContext{
		bindingByTag: map[int32]*Binding{binding.tag: binding, unsafeBinding.tag: unsafeBinding},
		groups: []*pbplan.Expr{{Expr: &pbplan.Expr_Col{Col: &pbplan.ColRef{
			RelPos: binding.tag,
			ColPos: 0,
		}}}},
		groupingFlag: []bool{true},
	}

	rejected, found := builder.mysqlFullGroupByRejectedColumn(ctx, []boundColumn{
		{name: "t.customer.account", relation: binding.tag, columnPos: 0},
		{name: "u.unsafe", relation: unsafeBinding.tag, columnPos: 0},
	})
	require.True(t, found)
	require.Equal(t, "u.unsafe", rejected)

	payload := []boundColumn{{name: "t.unsafe", relation: binding.tag, columnPos: 1}}
	_, found = builder.mysqlFullGroupByRejectedColumn(ctx, payload)
	require.False(t, found)

	convertedColumn := &pbplan.Expr{Expr: &pbplan.Expr_F{F: &pbplan.Function{Args: []*pbplan.Expr{
		{Expr: &pbplan.Expr_Lit{Lit: &pbplan.Literal{}}},
		{Expr: &pbplan.Expr_Col{Col: &pbplan.ColRef{RelPos: binding.tag, ColPos: 0}}},
	}}}}
	require.True(t, builder.mysqlFullGroupByAllowsColRef(ctx, convertedColumn))
	ctx.groupingFlag[0] = false
	require.False(t, builder.mysqlFullGroupByAllowsColRef(ctx, convertedColumn))
	_, found = builder.mysqlFullGroupByRejectedColumn(ctx, payload)
	require.True(t, found, "a previous grouping set must not authorize the projection")
}

func BenchmarkGroupByUniqueKeys(b *testing.B) {
	for _, width := range []int{16, 256, 1024} {
		b.Run(strconv.Itoa(width), func(b *testing.B) {
			table := &pbplan.TableDef{}
			names := make([]string, width)
			columns := make([]boundColumn, width)
			for i := range names {
				names[i] = "c" + strconv.Itoa(i)
				table.Cols = append(table.Cols, &pbplan.ColDef{
					Name: names[i], Typ: pbplan.Type{Id: int32(types.T_int64)}, Default: &pbplan.Default{},
				})
				columns[i] = boundColumn{name: names[i], relation: 1, columnPos: int32(i)}
			}
			for _, name := range names[:12] {
				table.Indexes = append(table.Indexes, &pbplan.IndexDef{
					Unique: true, TableExist: true, IndexTableName: "idx_" + name, Parts: []string{name},
				})
			}
			builder := &QueryBuilder{qry: &pbplan.Query{Nodes: []*pbplan.Node{{NodeType: pbplan.Node_TABLE_SCAN, TableDef: table}}}}
			ctx := &BindContext{
				bindingByTag: map[int32]*Binding{1: NewBinding(1, 0, "", "t", 0, names, nil, nil, false, nil)},
				groups:       []*Expr{{Expr: &pbplan.Expr_Col{Col: &pbplan.ColRef{RelPos: 1, ColPos: 11}}}},
			}
			b.ReportAllocs()
			for b.Loop() {
				if name, rejected := builder.mysqlFullGroupByRejectedColumn(ctx, columns); rejected {
					b.Fatal(name)
				}
			}
		})
	}
}

func TestGroupByDependencyGroupingMaskIsolation(t *testing.T) {
	typ := pbplan.Type{Id: int32(types.T_int64)}
	table := &pbplan.TableDef{
		Cols: []*pbplan.ColDef{{Name: "id", Typ: typ}, {Name: "value", Typ: typ}},
		Pkey: &pbplan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
	}
	builder := &QueryBuilder{qry: &pbplan.Query{Nodes: []*pbplan.Node{{NodeType: pbplan.Node_TABLE_SCAN, BindingTags: []int32{1}, TableDef: table}}}}
	ctx := &BindContext{fullGroupByInputReady: true, groupingFlag: []bool{true},
		groups: []*Expr{{Typ: typ, Expr: &pbplan.Expr_Col{Col: &pbplan.ColRef{RelPos: 1, ColPos: 0}}}}}
	require.True(t, builder.fullGroupByDependencyAllows(ctx, 1, 1))
	relation := ctx.fullGroupByProof.relation
	ctx.groupingFlag[0] = false
	require.False(t, builder.fullGroupByDependencyAllows(ctx, 1, 1))
	ctx.groupingFlag[0] = true
	require.True(t, builder.fullGroupByDependencyAllows(ctx, 1, 1))
	require.Same(t, relation, ctx.fullGroupByProof.relation, "reuse immutable facts, not a stale grouping closure")
}

func TestGroupByEqualityRejectsChangedBoundDomain(t *testing.T) {
	typ := pbplan.Type{Id: int32(types.T_uint64)}
	r := newFullGroupByRelation()
	r.columns[fullGroupByColumn{1, 0}] = typ
	r.columns[fullGroupByColumn{2, 0}] = typ
	left := &Expr{Typ: typ, Expr: &pbplan.Expr_Col{Col: &pbplan.ColRef{RelPos: 1, ColPos: 0}}}
	right := &Expr{Typ: typ, Expr: &pbplan.Expr_Col{Col: &pbplan.ColRef{RelPos: 2, ColPos: 0}}}
	expr := &Expr{Expr: &pbplan.Expr_F{F: &pbplan.Function{Func: &pbplan.ObjectRef{ObjName: "="}, Args: []*Expr{left, right}}}}
	_, _, ok := r.equality(expr)
	require.True(t, ok)
	left.Typ.Id = int32(types.T_float64)
	right.Typ.Id = int32(types.T_float64)
	_, _, ok = r.equality(expr)
	require.False(t, ok, "storage uniqueness cannot justify equality in a lossy resolved domain")
}

func TestGroupByPrimaryKeyMetadataAndDomainGuards(t *testing.T) {
	intType := pbplan.Type{Id: int32(types.T_int32)}
	decValid := pbplan.Type{Id: int32(types.T_decimal64), Width: 10, Scale: 2}
	decOtherScale := pbplan.Type{Id: int32(types.T_decimal64), Width: 10, Scale: 3}
	decInvalid := pbplan.Type{Id: int32(types.T_decimal64), Width: 0, Scale: 2}
	varcharLegacy := pbplan.Type{Id: int32(types.T_varchar), Width: 16}
	varcharCI := pbplan.Type{Id: int32(types.T_varchar), Width: 16, EnumEncoding: uint32(types.CharsetUTF8)}

	// primaryKeyColumnPositions edge cases
	_, ok := primaryKeyColumnPositions(nil)
	require.False(t, ok)
	_, ok = primaryKeyColumnPositions(&pbplan.TableDef{Pkey: &pbplan.PrimaryKeyDef{PkeyColName: catalog.FakePrimaryKeyColName}})
	require.False(t, ok)
	_, ok = primaryKeyColumnPositions(&pbplan.TableDef{Pkey: &pbplan.PrimaryKeyDef{PkeyColName: catalog.CPrimaryKeyColName}})
	require.False(t, ok)
	_, ok = primaryKeyColumnPositions(&pbplan.TableDef{Pkey: &pbplan.PrimaryKeyDef{PkeyColName: catalog.PrefixPriColName + "002id"}})
	require.False(t, ok)
	_, ok = primaryKeyColumnPositions(&pbplan.TableDef{
		Cols: []*pbplan.ColDef{{Name: "id", Typ: intType}},
		Pkey: &pbplan.PrimaryKeyDef{PkeyColName: "id"},
	})
	require.True(t, ok)
	_, ok = primaryKeyColumnPositions(&pbplan.TableDef{
		Cols: []*pbplan.ColDef{{Name: "id", Typ: intType}, {Name: "other", Typ: intType}},
		Pkey: &pbplan.PrimaryKeyDef{PkeyColName: "other", Names: []string{"id"}},
	})
	require.False(t, ok)
	_, ok = primaryKeyColumnPositions(&pbplan.TableDef{
		Cols: []*pbplan.ColDef{{Name: "a", Typ: intType}, {Name: "b", Typ: intType}},
		Pkey: &pbplan.PrimaryKeyDef{PkeyColName: "wrong_storage", Names: []string{"a", "b"}},
	})
	require.False(t, ok)
	_, ok = primaryKeyColumnPositions(&pbplan.TableDef{
		Cols: []*pbplan.ColDef{{Name: "a", Typ: intType}, {Name: "b", Typ: intType}},
		Pkey: &pbplan.PrimaryKeyDef{PkeyColName: catalog.PrefixPriColName + "001a001b", Names: []string{"a", "b"}},
	})
	require.True(t, ok)
	_, ok = primaryKeyColumnPositions(&pbplan.TableDef{
		Cols: []*pbplan.ColDef{{Name: "a", Typ: intType}},
		Pkey: &pbplan.PrimaryKeyDef{PkeyColName: catalog.CPrimaryKeyColName, Names: []string{"a", "A"}},
	})
	require.False(t, ok)
	_, ok = primaryKeyColumnPositions(&pbplan.TableDef{
		Cols: []*pbplan.ColDef{{Name: "a", Typ: intType}},
		Pkey: &pbplan.PrimaryKeyDef{PkeyColName: catalog.CPrimaryKeyColName, Names: []string{"a", "missing"}},
	})
	require.False(t, ok)
	require.False(t, isCompositePrimaryKeyStorageColumnName(catalog.CPrimaryKeyColName, []string{""}))
	require.False(t, isCompositePrimaryKeyStorageColumnName("legacy", []string{strings.Repeat("x", 1000)}))

	// Decimal and cross-domain checks
	require.True(t, fullGroupByValidDecimalPlanType(decValid))
	require.False(t, fullGroupByValidDecimalPlanType(decInvalid))
	require.False(t, fullGroupByValidDecimalPlanType(intType))
	require.True(t, primaryKeyColumnTypeSupportsSQLEqualityProof(decValid))
	require.False(t, primaryKeyColumnTypeSupportsSQLEqualityProof(decInvalid))
	require.True(t, sqlEqualityJoinUsesOneIdentityDomain(decValid, decValid))
	require.False(t, sqlEqualityJoinUsesOneIdentityDomain(decValid, decOtherScale))
	require.True(t, sqlEqualityJoinUsesOneIdentityDomain(varcharLegacy, varcharLegacy))
	require.False(t, sqlEqualityJoinUsesOneIdentityDomain(varcharLegacy, varcharCI))
	require.False(t, sqlEqualityJoinUsesOneIdentityDomain(intType, pbplan.Type{Id: int32(types.T_int64)}))

	// tableColumnPosition conflict checks
	_, ok = tableColumnPosition(nil, "a")
	require.False(t, ok)
	_, ok = tableColumnPosition(&pbplan.TableDef{
		Name2ColIndex: map[string]int32{"a": 0, "A": 1},
		Cols:          []*pbplan.ColDef{{Name: "a"}, {Name: "b"}},
	}, "a")
	require.False(t, ok)
	_, ok = tableColumnPosition(&pbplan.TableDef{
		Cols: []*pbplan.ColDef{{Name: "a"}, {Name: "A"}},
	}, "a")
	require.False(t, ok)
	_, ok = tableColumnPosition(&pbplan.TableDef{
		Name2ColIndex: map[string]int32{"a": 1},
		Cols:          []*pbplan.ColDef{{Name: "a"}, {Name: "b"}},
	}, "a")
	require.False(t, ok)
	pos, ok := tableColumnPosition(&pbplan.TableDef{
		Name2ColIndex: map[string]int32{"a": 0},
		Cols:          []*pbplan.ColDef{{Name: "a"}},
	}, "A")
	require.True(t, ok)
	require.Equal(t, int32(0), pos)

	// Single-value expression and nested AND filter edge cases
	filterListHasSingleValueEqualityOnCol := (&BindContext{}).filterListHasSingleValueEqualityOnCol
	colExpr := &Expr{Typ: intType, Expr: &pbplan.Expr_Col{Col: &pbplan.ColRef{RelPos: 1, ColPos: 0}}}
	litExpr := makePlan2Int32ConstExprWithType(7)
	litInt64Expr := makePlan2Int64ConstExprWithType(7)
	eqExpr := &Expr{Expr: &pbplan.Expr_F{F: &pbplan.Function{Func: &pbplan.ObjectRef{ObjName: "="}, Args: []*Expr{colExpr, litExpr}}}}
	andExpr := &Expr{Expr: &pbplan.Expr_F{F: &pbplan.Function{Func: &pbplan.ObjectRef{ObjName: "and"}, Args: []*Expr{nil, eqExpr}}}}
	require.True(t, filterListHasSingleValueEqualityOnCol([]*Expr{andExpr}, 1, 0, &intType))
	require.False(t, filterListHasSingleValueEqualityOnCol([]*Expr{andExpr}, 1, 1, &intType))
	// Mismatched column vs declared type, cross-type int32/int64, non-identity overload slot 1,
	// and mixed DATETIME/TIMESTAMP temporal overload are rejected, while same-domain temporal equality passes.
	int64Type := pbplan.Type{Id: int32(types.T_int64)}
	require.False(t, filterListHasSingleValueEqualityOnCol([]*Expr{eqExpr}, 1, 0, &int64Type))
	crossTypeEq := &Expr{Expr: &pbplan.Expr_F{F: &pbplan.Function{Func: &pbplan.ObjectRef{ObjName: "="}, Args: []*Expr{colExpr, litInt64Expr}}}}
	require.False(t, filterListHasSingleValueEqualityOnCol([]*Expr{crossTypeEq}, 1, 0, &intType))
	collatedEqObj := function.EncodeOverloadID(function.EQUAL, 1)
	collatedSlotEq := &Expr{Expr: &pbplan.Expr_F{F: &pbplan.Function{Func: &pbplan.ObjectRef{Obj: collatedEqObj, ObjName: "="}, Args: []*Expr{colExpr, litExpr}}}}
	require.False(t, filterListHasSingleValueEqualityOnCol([]*Expr{collatedSlotEq}, 1, 0, &intType))
	temporalObj := function.EncodeOverloadID(function.EQUAL, function.TemporalComparisonOverload)
	dtType := pbplan.Type{Id: int32(types.T_datetime), Scale: 6}
	tsType := pbplan.Type{Id: int32(types.T_timestamp), Scale: 6}
	dtCol := &Expr{Typ: dtType, Expr: &pbplan.Expr_Col{Col: &pbplan.ColRef{RelPos: 1, ColPos: 0}}}
	dtLit := &Expr{Typ: dtType, Expr: &pbplan.Expr_Lit{Lit: &pbplan.Literal{Value: &pbplan.Literal_Datetimeval{Datetimeval: 1}}}}
	tsLit := &Expr{Typ: tsType, Expr: &pbplan.Expr_Lit{Lit: &pbplan.Literal{Value: &pbplan.Literal_Timestampval{Timestampval: 1}}}}
	mixedTemporalEq := &Expr{Expr: &pbplan.Expr_F{F: &pbplan.Function{Func: &pbplan.ObjectRef{Obj: temporalObj, ObjName: "="}, Args: []*Expr{dtCol, tsLit}}}}
	sameTemporalEq := &Expr{Expr: &pbplan.Expr_F{F: &pbplan.Function{Func: &pbplan.ObjectRef{Obj: temporalObj, ObjName: "="}, Args: []*Expr{dtCol, dtLit}}}}
	require.False(t, filterListHasSingleValueEqualityOnCol([]*Expr{mixedTemporalEq}, 1, 0, &dtType))
	require.True(t, filterListHasSingleValueEqualityOnCol([]*Expr{sameTemporalEq}, 1, 0, &dtType))
	// Special display wrapper with mismatched source domain is rejected.
	setType := pbplan.Type{Id: int32(types.T_uint64), Enumvalues: "a,b"}
	setOtherType := pbplan.Type{Id: int32(types.T_uint64), Enumvalues: "a,c"}
	setCol := &Expr{Typ: setType, Expr: &pbplan.Expr_Col{Col: &pbplan.ColRef{RelPos: 1, ColPos: 0}}}
	setDisp := &Expr{
		Typ: varcharLegacy,
		Expr: &pbplan.Expr_F{F: &pbplan.Function{
			Func: &pbplan.ObjectRef{Obj: function.EncodeOverloadID(function.CAST_INDEX_TO_SET_VALUE, 0), ObjName: "cast_index_to_set_value"},
			Args: []*Expr{makePlan2StringConstExprWithType("a,b"), setCol},
		}},
	}
	setEq := &Expr{Expr: &pbplan.Expr_F{F: &pbplan.Function{Func: &pbplan.ObjectRef{ObjName: "="}, Args: []*Expr{setDisp, makePlan2StringConstExprWithType("a")}}}}
	require.True(t, filterListHasSingleValueEqualityOnCol([]*Expr{setEq}, 1, 0, &setType))
	require.False(t, filterListHasSingleValueEqualityOnCol([]*Expr{setEq}, 1, 0, &setOtherType))
	// Direct stored ENUM equality checks identical enum domain.
	enumType := pbplan.Type{Id: int32(types.T_enum), Enumvalues: "open,closed"}
	enumOtherType := pbplan.Type{Id: int32(types.T_enum), Enumvalues: "open,pending"}
	enumCol := &Expr{Typ: enumType, Expr: &pbplan.Expr_Col{Col: &pbplan.ColRef{RelPos: 1, ColPos: 0}}}
	enumLit := &Expr{Typ: enumType, Expr: &pbplan.Expr_Lit{Lit: &pbplan.Literal{Value: &pbplan.Literal_EnumVal{EnumVal: 1}}}}
	enumOtherLit := &Expr{Typ: enumOtherType, Expr: &pbplan.Expr_Lit{Lit: &pbplan.Literal{Value: &pbplan.Literal_EnumVal{EnumVal: 1}}}}
	enumEq := &Expr{Expr: &pbplan.Expr_F{F: &pbplan.Function{Func: &pbplan.ObjectRef{ObjName: "="}, Args: []*Expr{enumCol, enumLit}}}}
	enumMismatchEq := &Expr{Expr: &pbplan.Expr_F{F: &pbplan.Function{Func: &pbplan.ObjectRef{ObjName: "="}, Args: []*Expr{enumCol, enumOtherLit}}}}
	require.True(t, filterListHasSingleValueEqualityOnCol([]*Expr{enumEq}, 1, 0, &enumType))
	require.False(t, filterListHasSingleValueEqualityOnCol([]*Expr{enumMismatchEq}, 1, 0, &enumType))
	// Cleared SET bitmap equality: reversible SET with slot-0 uint64 equality passes,
	// while non-reversible SET, mismatched SET RHS, or non-EQUAL/temporal overload is rejected.
	uint64Type := pbplan.Type{Id: int32(types.T_uint64)}
	clearedSetCol := &Expr{Typ: uint64Type, Expr: &pbplan.Expr_Col{Col: &pbplan.ColRef{RelPos: 1, ColPos: 0}}}
	uint64Lit := makePlan2Uint64ConstExprWithType(1)
	slot0EqObj := function.EncodeOverloadID(function.EQUAL, 0)
	setBitmapEq := &Expr{Expr: &pbplan.Expr_F{F: &pbplan.Function{Func: &pbplan.ObjectRef{Obj: slot0EqObj, ObjName: "="}, Args: []*Expr{clearedSetCol, uint64Lit}}}}
	setNonRevType := pbplan.Type{Id: int32(types.T_uint64), Enumvalues: ",a"}
	setBitmapWrongScale := &Expr{Typ: pbplan.Type{Id: int32(types.T_uint64), Scale: 1}, Expr: &pbplan.Expr_Col{Col: &pbplan.ColRef{RelPos: 1, ColPos: 0}}}
	setBitmapWrongScaleEq := &Expr{Expr: &pbplan.Expr_F{F: &pbplan.Function{Func: &pbplan.ObjectRef{Obj: slot0EqObj, ObjName: "="}, Args: []*Expr{setBitmapWrongScale, uint64Lit}}}}
	setBitmapTemporalEq := &Expr{Expr: &pbplan.Expr_F{F: &pbplan.Function{Func: &pbplan.ObjectRef{Obj: temporalObj, ObjName: "="}, Args: []*Expr{clearedSetCol, uint64Lit}}}}
	nonEqualObj := function.EncodeOverloadID(function.NOT_EQUAL, 0)
	nonEqualFn := &pbplan.Function{Func: &pbplan.ObjectRef{Obj: nonEqualObj, ObjName: "="}, Args: []*Expr{clearedSetCol, uint64Lit}}
	setRhsLit := &Expr{Typ: setOtherType, Expr: &pbplan.Expr_Lit{Lit: &pbplan.Literal{Value: &pbplan.Literal_U64Val{U64Val: 1}}}}
	setBitmapMismatchedRhsEq := &Expr{Expr: &pbplan.Expr_F{F: &pbplan.Function{Func: &pbplan.ObjectRef{Obj: slot0EqObj, ObjName: "="}, Args: []*Expr{clearedSetCol, setRhsLit}}}}
	require.True(t, filterListHasSingleValueEqualityOnCol([]*Expr{setBitmapEq}, 1, 0, &setType))
	require.False(t, filterListHasSingleValueEqualityOnCol([]*Expr{setBitmapEq}, 1, 0, &setNonRevType))
	require.False(t, filterListHasSingleValueEqualityOnCol([]*Expr{setBitmapWrongScaleEq}, 1, 0, &setType))
	require.False(t, filterListHasSingleValueEqualityOnCol([]*Expr{setBitmapTemporalEq}, 1, 0, &setType))
	require.False(t, filterListHasSingleValueEqualityOnCol([]*Expr{setBitmapMismatchedRhsEq}, 1, 0, &setType))
	require.False(t, isFullGroupByEqualityFunc(nil))
	require.False(t, isFullGroupByEqualityFunc(nonEqualFn))

	// Primary key component eligibility guards: hidden, generated, nullable rejected; legacy nil Default preserved.
	_, ok = sqlEqualityCompatiblePrimaryKeyColumnPositions(&pbplan.TableDef{
		Cols: []*pbplan.ColDef{{Name: "id", Typ: intType, Hidden: true}},
		Pkey: &pbplan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
	})
	require.False(t, ok)
	_, ok = sqlEqualityCompatiblePrimaryKeyColumnPositions(&pbplan.TableDef{
		Cols: []*pbplan.ColDef{{Name: "id", Typ: intType, GeneratedCol: &pbplan.GeneratedCol{IsStored: true}}},
		Pkey: &pbplan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
	})
	require.False(t, ok)
	_, ok = sqlEqualityCompatiblePrimaryKeyColumnPositions(&pbplan.TableDef{
		Cols: []*pbplan.ColDef{{Name: "id", Typ: intType, Default: &pbplan.Default{NullAbility: true}}},
		Pkey: &pbplan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
	})
	require.False(t, ok)
	_, ok = sqlEqualityCompatiblePrimaryKeyColumnPositions(&pbplan.TableDef{
		Cols: []*pbplan.ColDef{{Name: "id", Typ: intType}},
		Pkey: &pbplan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
	})
	require.True(t, ok)

	// fullGroupByBindingColumnType bounds checks
	require.Nil(t, fullGroupByBindingColumnType(nil, 0))
	require.Nil(t, fullGroupByBindingColumnType(&Binding{types: []*pbplan.Type{&intType}}, -1))
	require.Nil(t, fullGroupByBindingColumnType(&Binding{types: []*pbplan.Type{&intType}}, 1))
	require.Equal(t, &intType, fullGroupByBindingColumnType(&Binding{types: []*pbplan.Type{&intType}}, 0))

	// Non-TABLE_SCAN node in groupByIncludesPrimaryKey is rejected.
	nonScanBuilder := &QueryBuilder{qry: &pbplan.Query{Nodes: []*pbplan.Node{{
		NodeType: pbplan.Node_PROJECT,
		TableDef: &pbplan.TableDef{Cols: []*pbplan.ColDef{{Name: "id", Typ: intType}}, Pkey: &pbplan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}}},
	}}}}
	require.False(t, nonScanBuilder.groupByIncludesPrimaryKey(&BindContext{}, NewBinding(1, 0, "", "p", 0, []string{"id"}, nil, nil, false, nil)))

	require.False(t, isMySQLFullGroupBySingleValueExpr(nil))
	require.False(t, isMySQLFullGroupBySingleValueExpr(&Expr{Expr: &pbplan.Expr_F{F: &pbplan.Function{}}}))
	require.False(t, isMySQLFullGroupBySingleValueExpr(&Expr{Expr: &pbplan.Expr_List{}}))
	require.True(t, isMySQLFullGroupBySingleValueExpr(&Expr{Expr: &pbplan.Expr_List{List: &pbplan.ExprList{List: []*Expr{litExpr}}}}))
	require.False(t, isMySQLFullGroupBySingleValueExpr(&Expr{Expr: &pbplan.Expr_List{List: &pbplan.ExprList{List: []*Expr{colExpr}}}}))

	// Diagnostic-capable but deterministic function vs volatile function
	bcExpr, err := BindFuncExprImplByPlanExpr(context.Background(), "bit_count", []*Expr{makePlan2StringConstExprWithType("3x")})
	require.NoError(t, err)
	require.True(t, isMySQLFullGroupBySingleValueExpr(bcExpr))
	bcExpr.GetF().Args[0] = colExpr
	require.False(t, isMySQLFullGroupBySingleValueExpr(bcExpr))
	refs := make(map[fullGroupByColumn]bool)
	cols := map[fullGroupByColumn]pbplan.Type{{1, 0}: intType}
	require.True(t, fullGroupByStableReferences(bcExpr, cols, refs))
	require.True(t, refs[fullGroupByColumn{1, 0}])
	require.False(t, fullGroupByStableReferences(bcExpr, nil, nil))
	require.False(t, fullGroupByStableReferences(nil, cols, refs))
	require.False(t, fullGroupByStableReferences(&Expr{Expr: &pbplan.Expr_F{F: &pbplan.Function{}}}, cols, refs))

	uuidExpr, err := BindFuncExprImplByPlanExpr(context.Background(), "uuid", nil)
	require.NoError(t, err)
	require.False(t, isMySQLFullGroupBySingleValueExpr(uuidExpr))
	require.False(t, fullGroupByStableReferences(uuidExpr, cols, refs))

	// Defensive bounds checks on builder helpers
	emptyBuilder := &QueryBuilder{qry: &pbplan.Query{}}
	badBinding := NewBinding(1, -1, "", "t", 0, []string{"a"}, nil, nil, false, nil)
	require.False(t, emptyBuilder.groupByIncludesPrimaryKey(&BindContext{}, badBinding))
	require.False(t, emptyBuilder.groupByIncludesNotNullUniqueKey(&BindContext{}, badBinding))
	require.False(t, emptyBuilder.fullGroupByDependencyAllows(&BindContext{fullGroupByInputReady: false}, 1, 0))
	require.Empty(t, emptyBuilder.fullGroupByRelation(-1, make(map[int32]bool)).columns)
	_, ok = fullGroupByUniqueKeyPositions(&pbplan.TableDef{}, nil)
	require.False(t, ok)
}
