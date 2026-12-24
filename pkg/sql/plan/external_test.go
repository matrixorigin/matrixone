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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	pbplan "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func plannerFilePruningNode(physicalCols ...string) *pbplan.Node {
	cols := make([]*pbplan.ColDef, 0, len(physicalCols)+1)
	physicalPositions := make(map[string]int32, len(physicalCols))
	for i, name := range physicalCols {
		cols = append(cols, &pbplan.ColDef{
			ColId: uint64(i + 1),
			Name:  name,
			Typ:   pbplan.Type{Id: int32(types.T_varchar)},
		})
		physicalPositions[name] = int32(i)
	}
	cols = append(cols, &pbplan.ColDef{
		ColId: catalog.ExternalFilePathColId,
		Name:  catalog.ExternalFilePath,
		Typ:   pbplan.Type{Id: int32(types.T_varchar)},
	})
	return &pbplan.Node{
		NodeType: pbplan.Node_EXTERNAL_SCAN,
		TableDef: &pbplan.TableDef{Cols: cols},
		ExternScan: &pbplan.ExternScan{
			Type:           int32(pbplan.ExternType_EXTERNAL_TB),
			TbColToDataCol: physicalPositions,
		},
	}
}

func plannerFilePruningColumn(pos int32, name string) *pbplan.Expr {
	return &pbplan.Expr{
		Typ:  pbplan.Type{Id: int32(types.T_varchar)},
		Expr: &pbplan.Expr_Col{Col: &pbplan.ColRef{ColPos: pos, Name: name}},
	}
}

func plannerFilePruningStringLiteral(value string) *pbplan.Expr {
	return &pbplan.Expr{
		Typ: pbplan.Type{Id: int32(types.T_varchar)},
		Expr: &pbplan.Expr_Lit{Lit: &pbplan.Literal{
			Value: &pbplan.Literal_Sval{Sval: value},
		}},
	}
}

func plannerFilePruningBoolLiteral(value bool) *pbplan.Expr {
	return &pbplan.Expr{
		Typ: pbplan.Type{Id: int32(types.T_bool)},
		Expr: &pbplan.Expr_Lit{Lit: &pbplan.Literal{
			Value: &pbplan.Literal_Bval{Bval: value},
		}},
	}
}

func plannerFilePruningFunction(name string, id int64, typ types.T, args ...*pbplan.Expr) *pbplan.Expr {
	return &pbplan.Expr{
		Typ: pbplan.Type{Id: int32(typ)},
		Expr: &pbplan.Expr_F{F: &pbplan.Function{
			Func: &pbplan.ObjectRef{Obj: id, ObjName: name},
			Args: args,
		}},
	}
}

func plannerFilePruningEqual(left, right *pbplan.Expr) *pbplan.Expr {
	return plannerFilePruningFunction("=", function.EqualFunctionEncodedID, types.T_bool, left, right)
}

func TestExternalFileLevelColumnUsesSchemaPosition(t *testing.T) {
	node := plannerFilePruningNode("customer.account", "customer.__mo_filepath", "account", catalog.ExternalFilePath)
	virtualPos := int32(len(node.TableDef.Cols) - 1)
	physicalFilepathNode := &pbplan.Node{
		TableDef: &pbplan.TableDef{Cols: []*pbplan.ColDef{{Name: catalog.ExternalFilePath}}},
		ExternScan: &pbplan.ExternScan{TbColToDataCol: map[string]int32{
			catalog.ExternalFilePath: 0,
		}},
	}
	wrongLastColumnNode := &pbplan.Node{
		TableDef:   &pbplan.TableDef{Cols: []*pbplan.ColDef{{Name: "account"}}},
		ExternScan: &pbplan.ExternScan{},
	}

	for _, test := range []struct {
		name string
		node *pbplan.Node
		col  *pbplan.ColRef
		want bool
	}{
		{name: "virtual filepath", node: node, col: &pbplan.ColRef{ColPos: virtualPos, Name: "ext.__mo_filepath"}, want: true},
		{name: "dotted physical account", node: node, col: &pbplan.ColRef{ColPos: 0, Name: "customer.account"}},
		{name: "dotted physical filepath", node: node, col: &pbplan.ColRef{ColPos: 1, Name: "customer.__mo_filepath"}},
		{name: "physical account", node: node, col: &pbplan.ColRef{ColPos: 2, Name: "account"}},
		{name: "physical exact filepath", node: node, col: &pbplan.ColRef{ColPos: 3, Name: catalog.ExternalFilePath}},
		{name: "physical filepath in metadata", node: physicalFilepathNode, col: &pbplan.ColRef{ColPos: 0, Name: catalog.ExternalFilePath}},
		{name: "last column has different name", node: wrongLastColumnNode, col: &pbplan.ColRef{ColPos: 0, Name: catalog.ExternalFilePath}},
		{name: "out of range", node: node, col: &pbplan.ColRef{ColPos: 99, Name: catalog.ExternalFilePath}},
		{name: "missing node", col: &pbplan.ColRef{ColPos: virtualPos, Name: catalog.ExternalFilePath}},
		{name: "missing column", node: node},
	} {
		t.Run(test.name, func(t *testing.T) {
			require.Equal(t, test.want, isFileLevelColumn(test.node, test.col))
		})
	}
}

func TestExternalFileLevelFilterClassifiesSafeExpressions(t *testing.T) {
	require.False(t, isSafeFileLevelFunction(nil))
	node := plannerFilePruningNode("account_id")
	filepathColumn := plannerFilePruningColumn(1, catalog.ExternalFilePath)
	physicalColumn := plannerFilePruningColumn(0, "account_id")
	filepathFilter := plannerFilePruningEqual(filepathColumn, plannerFilePruningStringLiteral("/x"))
	physicalFilter := plannerFilePruningEqual(physicalColumn, plannerFilePruningStringLiteral("x"))
	literal := plannerFilePruningBoolLiteral(true)
	list := func(items ...*pbplan.Expr) *pbplan.Expr {
		return &pbplan.Expr{Expr: &pbplan.Expr_List{List: &pbplan.ExprList{List: items}}}
	}

	for _, test := range []struct {
		name           string
		expr           *pbplan.Expr
		hasFileLevel   bool
		hasUnsupported bool
	}{
		{name: "nil expression"},
		{name: "empty expression", expr: &pbplan.Expr{}, hasUnsupported: true},
		{name: "nil column", expr: &pbplan.Expr{Expr: &pbplan.Expr_Col{}}, hasUnsupported: true},
		{name: "nil function", expr: &pbplan.Expr{Expr: &pbplan.Expr_F{}}, hasUnsupported: true},
		{name: "nil list", expr: &pbplan.Expr{Expr: &pbplan.Expr_List{}}},
		{name: "literal", expr: literal},
		{name: "virtual list", expr: list(filepathColumn, literal), hasFileLevel: true},
		{name: "mixed function", expr: plannerFilePruningEqual(filepathColumn, physicalColumn), hasFileLevel: true, hasUnsupported: true},
		{name: "mixed list", expr: list(filepathColumn, physicalColumn), hasFileLevel: true, hasUnsupported: true},
		{name: "unsupported expression", expr: &pbplan.Expr{Expr: &pbplan.Expr_Raw{Raw: &pbplan.RawColRef{}}}, hasUnsupported: true},
	} {
		t.Run("columns/"+test.name, func(t *testing.T) {
			hasFileLevel, hasUnsupported := classifyFileLevelColumns(node, test.expr)
			require.Equal(t, test.hasFileLevel, hasFileLevel)
			require.Equal(t, test.hasUnsupported, hasUnsupported)
		})
	}

	for _, test := range []struct {
		name string
		expr *pbplan.Expr
		want bool
	}{
		{name: "nil expression"},
		{name: "non function", expr: literal},
		{name: "nil function", expr: &pbplan.Expr{Expr: &pbplan.Expr_F{}}},
		{name: "missing metadata", expr: &pbplan.Expr{Expr: &pbplan.Expr_F{F: &pbplan.Function{}}}},
		{name: "unknown function", expr: plannerFilePruningFunction("unknown", -1, types.T_bool, filepathFilter)},
		{name: "empty or", expr: plannerFilePruningFunction("or", int64(function.OR)<<32, types.T_bool)},
		{name: "filepath", expr: filepathFilter, want: true},
		{name: "physical", expr: physicalFilter},
		{name: "or filepath branches", expr: plannerFilePruningFunction("or", int64(function.OR)<<32, types.T_bool, filepathFilter, filepathFilter), want: true},
		{name: "or physical branch", expr: plannerFilePruningFunction("or", int64(function.OR)<<32, types.T_bool, filepathFilter, physicalFilter)},
		{name: "or literal branch", expr: plannerFilePruningFunction("or", int64(function.OR)<<32, types.T_bool, filepathFilter, literal)},
	} {
		t.Run("filter/"+test.name, func(t *testing.T) {
			require.Equal(t, test.want, isFileLevelFilter(node, test.expr))
		})
	}

	randFn, err := function.GetFunctionByName(context.Background(), "rand", nil)
	require.NoError(t, err)
	lessFn, err := function.GetFunctionByName(context.Background(), "<", []types.Type{types.T_float64.ToType(), types.T_float64.ToType()})
	require.NoError(t, err)
	randExpr := plannerFilePruningFunction("rand", randFn.GetEncodedOverloadID(), types.T_float64)
	randFilter := plannerFilePruningFunction("<", lessFn.GetEncodedOverloadID(), types.T_bool, randExpr, &pbplan.Expr{
		Typ:  pbplan.Type{Id: int32(types.T_float64)},
		Expr: &pbplan.Expr_Lit{Lit: &pbplan.Literal{Value: &pbplan.Literal_Dval{Dval: 0.5}}},
	})
	volatileFilter := plannerFilePruningFunction("and", function.AndFunctionEncodedID, types.T_bool, randFilter, filepathFilter)
	require.False(t, isFileLevelFilter(node, volatileFilter), "volatile predicates must stay at row level")

	currentDateFn, err := function.GetFunctionByName(context.Background(), "current_date", nil)
	require.NoError(t, err)
	realtimeFilter := plannerFilePruningFunction("and", function.AndFunctionEncodedID, types.T_bool,
		plannerFilePruningFunction("current_date", currentDateFn.GetEncodedOverloadID(), types.T_date), filepathFilter)
	require.False(t, isFileLevelFilter(node, realtimeFilter), "time-dependent predicates must stay at row level")

	moLogDateFn, err := function.GetFunctionByName(context.Background(), "mo_log_date", []types.Type{types.T_varchar.ToType()})
	require.NoError(t, err)
	require.True(t, isSafeFileLevelFunction(&pbplan.Function{Func: &pbplan.ObjectRef{
		Obj: moLogDateFn.GetEncodedOverloadID(), ObjName: "mo_log_date",
	}}), "the deterministic filepath date extractor remains eligible for pruning")

	strToDateExpr := plannerFilePruningFunction("str_to_date", function.EncodeOverloadID(function.STR_TO_DATE, 1), types.T_date,
		filepathColumn,
		plannerFilePruningStringLiteral("%Y-%m-%d"),
		&pbplan.Expr{Typ: pbplan.Type{Id: int32(types.T_date)}, Expr: &pbplan.Expr_Lit{Lit: &pbplan.Literal{Value: &pbplan.Literal_Dateval{Dateval: 0}}}},
	)
	isNotNullFn, err := function.GetFunctionByName(context.Background(), "isnotnull", []types.Type{types.T_date.ToType()})
	require.NoError(t, err)
	strToDateFilter := plannerFilePruningFunction("isnotnull", isNotNullFn.GetEncodedOverloadID(), types.T_bool, strToDateExpr)
	require.False(t, isFileLevelFilter(node, strToDateFilter), "row-scoped diagnostic predicates must stay at row level")
	require.False(t, isFileLevelFilter(node, plannerFilePruningFunction("or", int64(function.OR)<<32, types.T_bool, filepathFilter, strToDateFilter)), "OR with row-scoped diagnostic branch must stay at row level")
}

func TestExternalFileFilteringKeepsPhysicalColumnsAtRowLevel(t *testing.T) {
	for _, columnName := range []string{"account", "customer.account", "customer.__mo_filepath"} {
		t.Run(columnName, func(t *testing.T) {
			filter := plannerFilePruningEqual(
				plannerFilePruningColumn(0, columnName), plannerFilePruningStringLiteral("row-account"))
			node := plannerFilePruningNode(columnName)
			node.FilterList = []*pbplan.Expr{filter}
			fileList := []string{"etl:/path-account/file.csv"}
			fileSize := []int64{1}

			gotFiles, gotSizes, leftover, err := filterByAccountAndFilename(
				context.Background(), node, testutil.NewProc(t), fileList, fileSize)
			require.NoError(t, err)
			require.Equal(t, fileList, gotFiles)
			require.Equal(t, fileSize, gotSizes)
			require.Equal(t, []*pbplan.Expr{filter}, leftover)
			require.Equal(t, []*pbplan.Expr{filter}, node.FilterList)
		})
	}
}

func TestExternalFileFilteringPrunesAfterColumnRemap(t *testing.T) {
	likeFn, err := function.GetFunctionByName(context.Background(), "like", []types.Type{
		types.T_varchar.ToType(), types.T_varchar.ToType(),
	})
	require.NoError(t, err)

	node := &pbplan.Node{
		NodeType: pbplan.Node_EXTERNAL_SCAN,
		TableDef: &pbplan.TableDef{Cols: []*pbplan.ColDef{
			{ColId: 1, Name: "a", Typ: pbplan.Type{Id: int32(types.T_varchar)}},
			{
				ColId: catalog.ExternalFilePathColId,
				Name:  catalog.ExternalFilePath,
				Typ:   pbplan.Type{Id: int32(types.T_varchar)},
			},
		}},
		ExternScan: &pbplan.ExternScan{
			Type: int32(pbplan.ExternType_EXTERNAL_TB),
			TbColToDataCol: map[string]int32{
				"a": 0,
				"b": 1,
			},
		},
	}
	filter := plannerFilePruningFunction("like", likeFn.GetEncodedOverloadID(), types.T_bool,
		plannerFilePruningColumn(1, catalog.ExternalFilePath),
		plannerFilePruningStringLiteral("%/csv/%"))
	node.FilterList = []*pbplan.Expr{filter}

	fileList := []string{"etl:/logs/csv/a.csv", "etl:/logs/tae/a.blk"}
	fileSize := []int64{10, 20}
	gotFiles, gotSizes, leftover, err := filterByAccountAndFilename(
		context.Background(), node, testutil.NewProc(t), fileList, fileSize,
	)

	require.NoError(t, err)
	require.Equal(t, fileList[:1], gotFiles)
	require.Equal(t, fileSize[:1], gotSizes)
	require.Empty(t, leftover)
	require.Equal(t, []*pbplan.Expr{filter}, node.FilterList)
}

func TestExternalFileFilteringReusesPreparedFilter(t *testing.T) {
	proc := testutil.NewProc(t)
	node := plannerFilePruningNode()
	parameter := &pbplan.Expr{
		Typ:  pbplan.Type{Id: int32(types.T_varchar)},
		Expr: &pbplan.Expr_P{P: &pbplan.ParamRef{Pos: 0}},
	}
	filter := plannerFilePruningEqual(plannerFilePruningColumn(0, catalog.ExternalFilePath), parameter)
	node.FilterList = []*pbplan.Expr{filter}

	params, err := proc.AllocVectorOfRows(types.T_varchar.ToType(), 1, nil)
	require.NoError(t, err)
	proc.SetPrepareParams(params)
	t.Cleanup(func() {
		proc.SetPrepareParams(nil)
		params.Free(proc.Mp())
	})

	fileList := []string{"etl:/a.csv", "etl:/b.csv"}
	fileSize := []int64{10, 20}
	require.NoError(t, vector.SetStringAt(params, 0, fileList[0], proc.Mp()))
	gotFiles, gotSizes, leftover, err := filterByAccountAndFilename(
		context.Background(), node, proc, fileList, fileSize)
	require.NoError(t, err)
	require.Equal(t, fileList[:1], gotFiles)
	require.Equal(t, fileSize[:1], gotSizes)
	require.Empty(t, leftover)
	require.Equal(t, []*pbplan.Expr{filter}, node.FilterList)

	require.NoError(t, vector.SetStringAt(params, 0, fileList[1], proc.Mp()))
	gotFiles, gotSizes, leftover, err = filterByAccountAndFilename(
		context.Background(), node, proc, fileList, fileSize)
	require.NoError(t, err)
	require.Equal(t, fileList[1:], gotFiles)
	require.Equal(t, fileSize[1:], gotSizes)
	require.Empty(t, leftover)
	require.Equal(t, []*pbplan.Expr{filter}, node.FilterList)
}

func TestExternalFileFilteringBroadcastsConstantResults(t *testing.T) {
	ifFn, err := function.GetFunctionByName(context.Background(), "if", []types.Type{
		types.T_bool.ToType(), types.T_bool.ToType(), types.T_bool.ToType(),
	})
	require.NoError(t, err)

	fileList := []string{"etl:/a.csv", "etl:/b.csv"}
	fileSize := []int64{10, 20}
	for _, test := range []struct {
		name      string
		thenValue bool
		wantFiles []string
		wantSizes []int64
	}{
		{name: "constant true", thenValue: true, wantFiles: fileList, wantSizes: fileSize},
		{name: "constant false", thenValue: false, wantFiles: []string{}, wantSizes: []int64{}},
	} {
		t.Run(test.name, func(t *testing.T) {
			node := plannerFilePruningNode()
			filepathFilter := plannerFilePruningEqual(
				plannerFilePruningStringLiteral("never-selected"),
				plannerFilePruningColumn(0, catalog.ExternalFilePath),
			)
			filter := plannerFilePruningFunction("if", ifFn.GetEncodedOverloadID(), types.T_bool,
				plannerFilePruningBoolLiteral(true), plannerFilePruningBoolLiteral(test.thenValue), filepathFilter)
			node.FilterList = []*pbplan.Expr{filter}

			gotFiles, gotSizes, leftover, err := filterByAccountAndFilename(
				context.Background(), node, testutil.NewProc(t), fileList, fileSize)
			require.NoError(t, err)
			require.Equal(t, test.wantFiles, gotFiles)
			require.Equal(t, test.wantSizes, gotSizes)
			require.Empty(t, leftover)
			require.Equal(t, []*pbplan.Expr{filter}, node.FilterList)
		})
	}
}

func TestExternalFileLevelFilterRejectsNestedZeroArgumentFunction(t *testing.T) {
	filter := &pbplan.Expr{
		Expr: &pbplan.Expr_F{
			F: &pbplan.Function{
				Func: &pbplan.ObjectRef{ObjName: ">"},
				Args: []*pbplan.Expr{
					{
						Expr: &pbplan.Expr_F{
							F: &pbplan.Function{Func: &pbplan.ObjectRef{ObjName: "rand"}},
						},
					},
					{
						Expr: &pbplan.Expr_Lit{Lit: &pbplan.Literal{}},
					},
				},
			},
		},
	}

	require.False(t, isFileLevelFilter(nil, filter))
}

// TestExternalScanTolerates: the decision to keep every record column through
// pruning is driven by the two error columns only. __mo_file_line is position
// metadata -- a query that asks for it alone must still fail on a bad record,
// so it must not make the scan hold the whole record.
func TestExternalScanTolerates(t *testing.T) {
	node := &pbplan.Node{
		NodeType: pbplan.Node_EXTERNAL_SCAN,
		TableDef: &pbplan.TableDef{
			Cols: []*pbplan.ColDef{
				{Name: "a", ColId: 1},
				{Name: catalog.ExternalFileLine, ColId: catalog.ExternalFileLineColId},
				{Name: catalog.ExternalErrorMessage, ColId: catalog.ExternalErrorMessageColId},
				{Name: catalog.ExternalErrorText, ColId: catalog.ExternalErrorTextColId},
			},
		},
		BindingTags: []int32{7},
	}
	const tag = 7
	ref := func(idx int32) map[[2]int32]int {
		return map[[2]int32]int{{tag, 0}: 1, {tag, idx}: 1}
	}

	require.False(t, externalScanTolerates(node, tag, map[[2]int32]int{{tag, 0}: 1}),
		"declared columns only")
	require.False(t, externalScanTolerates(node, tag, ref(1)),
		"__mo_file_line alone must not switch tolerance on")
	require.True(t, externalScanTolerates(node, tag, ref(2)), "__mo_error_message")
	require.True(t, externalScanTolerates(node, tag, ref(3)), "__mo_error_text")

	// keyed on the reserved column id, not the name: a user column that
	// happens to carry the name cannot switch tolerance on
	lookalike := &pbplan.Node{
		NodeType:    pbplan.Node_EXTERNAL_SCAN,
		TableDef:    &pbplan.TableDef{Cols: []*pbplan.ColDef{{Name: catalog.ExternalErrorMessage, ColId: 1}}},
		BindingTags: []int32{tag},
	}
	require.False(t, externalScanTolerates(lookalike, tag, map[[2]int32]int{{tag, 0}: 1}))
}

func TestPlannerFileCastResidual(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	node := plannerFilePruningNode()
	fileCol := plannerFilePruningColumn(0, catalog.ExternalFilePath)
	concatExpr, err := BindFuncExprImplByPlanExpr(t.Context(), "concat", []*Expr{
		makePlan2StringConstExprWithType("5x"),
		DeepCopyExpr(fileCol),
	})
	require.NoError(t, err)
	cast, err := appendExplicitCastBeforeExpr(t.Context(), concatExpr, Type{Id: int32(types.T_int64)})
	require.NoError(t, err)
	diagPred, err := BindFuncExprImplByPlanExpr(t.Context(), "=", []*Expr{cast, makePlan2Int64ConstExprWithType(5)})
	require.NoError(t, err)
	purePred, err := BindFuncExprImplByPlanExpr(t.Context(), "=", []*Expr{DeepCopyExpr(fileCol), makePlan2StringConstExprWithType("keep.csv")})
	require.NoError(t, err)

	// Pure conjunct prunes files while diagnostic CAST conjunct remains in residual.
	node.FilterList = []*Expr{purePred, diagPred}
	require.True(t, isFileLevelFilter(node, purePred))
	require.False(t, isFileLevelFilter(node, diagPred))
	files, sizes, left, err := filterFileList(proc.Ctx, node, proc, []string{"drop.csv", "keep.csv"}, []int64{10, 20})
	require.NoError(t, err)
	require.Equal(t, []string{"keep.csv"}, files)
	require.Equal(t, []int64{20}, sizes)
	require.Len(t, left, 1)
	require.Same(t, diagPred, left[0])

	// OR combining a pure branch with a diagnostic CAST branch stays in residual.
	orPred, err := BindFuncExprImplByPlanExpr(t.Context(), "or", []*Expr{purePred, diagPred})
	require.NoError(t, err)
	require.False(t, isFileLevelFilter(node, orPred))

	// Legacy CAST (SyntaxExplicitCast=false) stays eligible for file pruning.
	cast.GetF().SyntaxExplicitCast = false
	require.True(t, isFileLevelFilter(node, diagPred))
}
