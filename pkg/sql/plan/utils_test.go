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

package plan

import (
	"context"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/stage"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDoResolveTimeStampInLocation(t *testing.T) {
	loc := time.FixedZone("UTC+8", 8*60*60)
	got, err := doResolveTimeStampInLocation("2026-12-20 12:00:00", loc)
	require.NoError(t, err)
	require.Equal(t, time.Date(2026, 12, 20, 12, 0, 0, 0, loc).UTC().UnixNano(), got)
}

func TestDoResolveTimeStampInLocationAcceptsExplicitOffset(t *testing.T) {
	loc := time.FixedZone("UTC+8", 8*60*60)
	got, err := doResolveTimeStampInLocation("2026-11-01 01:30:00 -05:00", loc)
	require.NoError(t, err)
	require.Equal(t, time.Date(2026, 11, 1, 6, 30, 0, 0, time.UTC).UnixNano(), got)
}

func TestDoResolveTimeStampInLocationRejectsExplicitOffsetOutsideUnixNanoRange(t *testing.T) {
	loc := time.FixedZone("UTC+8", 8*60*60)
	got, err := doResolveTimeStampInLocation("2999-01-01 00:00:00 +00:00", loc)
	require.ErrorContains(t, err, "outside the range representable by UnixNano")
	require.Zero(t, got)
}

func TestReadDirHiddenPaths(t *testing.T) {
	ctx := fileservice.WithSQLFileAccess(context.Background(), "sys", "moadmin")
	root := t.TempDir()
	contents := map[string]string{
		".data/part-1.csv":     "1\n",
		".data/part-2.csv":     "22\n",
		".data/.part-3.csv":    "333\n",
		"visible/part-1.csv":   "4\n",
		"visible/.inner/a.csv": "55\n",
		".top.csv":             "6\n",
	}
	for name, data := range contents {
		file := filepath.Join(root, name)
		require.NoError(t, os.MkdirAll(filepath.Dir(file), 0700))
		require.NoError(t, os.WriteFile(file, []byte(data), 0600))
	}
	require.NoError(t, os.Symlink(filepath.Join(root, ".data"), filepath.Join(root, ".link")))
	require.NoError(t, os.Symlink(".top.csv", filepath.Join(root, ".alias.csv")))
	require.NoError(t, os.Symlink(".top.csv", filepath.Join(root, "alias.csv")))
	contents[".link/part-1.csv"] = contents[".data/part-1.csv"]
	contents[".alias.csv"] = contents[".top.csv"]
	contents["alias.csv"] = contents[".top.csv"]
	fs, err := fileservice.NewLocalETLFS("etl", root)
	require.NoError(t, err)
	t.Cleanup(func() { fs.Close(ctx) })
	for _, pathType := range []struct{ name, prefix string }{{"absolute", root}, {"named ETL", "etl:"}} {
		t.Run(pathType.name, func(t *testing.T) {
			prefix := pathType.prefix
			for _, tc := range []struct {
				name, pattern string
				want          []string
			}{
				{"literal hidden directory", ".data/part-1.csv", []string{".data/part-1.csv"}},
				{"glob below hidden directory", ".data/part-*.csv", []string{".data/part-1.csv", ".data/part-2.csv"}},
				{"explicit hidden glob", ".data/.part-*.csv", []string{".data/.part-3.csv"}},
				{"literal hidden file", ".top.csv", []string{".top.csv"}},
				{"directory symlink", ".link/part-1.csv", []string{".link/part-1.csv"}},
				{"hidden file symlink", ".alias.csv", []string{".alias.csv"}},
				{"visible file symlink", "alias*.csv", []string{"alias.csv"}},
				{"ordinary glob omits hidden directories", "*/part-*.csv", []string{"visible/part-1.csv"}},
				{"ordinary glob omits hidden files", ".data/*.csv", []string{".data/part-1.csv", ".data/part-2.csv"}},
				{"hidden directory after glob", "*/.inner/*.csv", []string{"visible/.inner/a.csv"}},
				{"dot glob traverses hidden directories", ".d*/part-1.csv", []string{".data/part-1.csv"}},
				{"missing literal directory", ".missing/part-*.csv", nil},
				{"missing literal file", ".data/.missing.csv", nil},
				{"directory is not a file", ".data", nil},
				{"file is not a directory", ".top.csv/*", nil},
			} {
				t.Run(tc.name, func(t *testing.T) {
					param := &tree.ExternParam{ExParamConst: tree.ExParamConst{
						Filepath: filepath.Join(prefix, tc.pattern),
					}, ExParam: tree.ExParam{Ctx: ctx, FileService: fs}}
					files, sizes, err := ReadDir(param)
					require.NoError(t, err)
					require.Len(t, files, len(tc.want))
					require.Len(t, sizes, len(files))
					got := make(map[string]int64)
					for i, file := range files {
						got[file] = sizes[i]
					}
					want := make(map[string]int64)
					for _, file := range tc.want {
						want[filepath.Join(prefix, file)] = int64(len(contents[file]))
					}
					require.Equal(t, want, got)
				})
			}
			param := &tree.ExternParam{ExParamConst: tree.ExParamConst{
				Filepath: filepath.Join(prefix, ".data", "["),
			}, ExParam: tree.ExParam{Ctx: ctx, FileService: fs}}
			_, _, err := ReadDir(param)
			require.ErrorIs(t, err, path.ErrBadPattern)
			cancelled, cancel := context.WithCancel(ctx)
			cancel()
			param.Ctx = cancelled
			param.Filepath = filepath.Join(prefix, ".data", "part-*.csv")
			_, _, err = ReadDir(param)
			require.ErrorIs(t, err, context.Canceled)
		})
	}
	_, err = os.Stat(filepath.Join(root, ".missing"))
	require.True(t, os.IsNotExist(err), "read-only discovery must not create a missing directory")
}

func TestSplitPlanConjunctionKeepsSharedVolatileMemoRoot(t *testing.T) {
	memo := func(id int32) *plan.Expr {
		return &plan.Expr{AuxId: id, Expr: &plan.Expr_Lit{Lit: &plan.Literal{}}}
	}
	fn := func(name string, args ...*plan.Expr) *plan.Expr {
		return &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{ObjName: name},
			Args: args,
		}}}
	}

	shared := fn("and",
		fn("!=", memo(-1), &plan.Expr{}),
		fn("!=", memo(-1), &plan.Expr{}))
	require.Equal(t, []*plan.Expr{shared}, splitPlanConjunction(shared))

	distinct := fn("and",
		fn("!=", memo(-1), &plan.Expr{}),
		fn("!=", memo(-2), &plan.Expr{}))
	require.Len(t, splitPlanConjunction(distinct), 2)

	outer := fn("and", shared, fn("=", &plan.Expr{}, &plan.Expr{}))
	split := splitPlanConjunction(outer)
	require.Len(t, split, 2)
	require.Same(t, shared, split[0])
}

func TestExprIsZonemappableRejectsVolatileRuntimeConstant(t *testing.T) {
	randFn, err := function.GetFunctionByName(context.Background(), "rand", nil)
	require.NoError(t, err)
	volatile := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_float64)},
		Expr: &plan.Expr_F{F: &plan.Function{Func: &plan.ObjectRef{
			Obj: randFn.GetEncodedOverloadID(), ObjName: "rand",
		}}},
	}

	require.False(t, ExprIsZonemappable(context.Background(), volatile))
	require.True(t, ExprIsZonemappable(context.Background(), MakePlan2Int64ConstExprWithType(1)))
}

func TestPreparedJSONComparisonParamPositionsIncludesMemberOfLeftParam(t *testing.T) {
	param := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_text)},
		Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 3}},
	}
	right := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_text)},
		Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 7}},
	}
	memberOf := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_int64)},
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{ObjName: function.JsonMemberOfFunctionName},
			Args: []*plan.Expr{param, right},
		}},
	}
	preparePlan := &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{
		Nodes: []*plan.Node{{ProjectList: []*plan.Expr{memberOf}}},
	}}}
	require.Equal(t, []int32{3, 7}, PreparedJSONComparisonParamPositions(preparePlan))
	require.Equal(t, []int32{3, 7}, PreparedJSONMemberOfParamPositions(preparePlan))
}

func TestPreparedJSONConstructorValueParamPositions(t *testing.T) {
	for _, tc := range []struct {
		name string
		want []int32
	}{
		{"json_array", []int32{0, 1, 2, 3, 4}},
		{"json_object", []int32{1, 3}},
		{"json_set", []int32{2, 4}},
		{"json_insert", []int32{2, 4}},
		{"json_replace", []int32{2, 4}},
		{"json_array_append", []int32{2, 4}},
		{"json_array_insert", []int32{2, 4}},
		{"concat", []int32{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := make([]*plan.Expr, 5)
			for i := range args {
				args[i] = &plan.Expr{Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: int32(i)}}}
			}
			expr := &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Func: &plan.ObjectRef{ObjName: tc.name}, Args: args}}}
			p := &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{Nodes: []*plan.Node{{ProjectList: []*plan.Expr{expr}}}}}}
			require.Equal(t, tc.want, PreparedJSONComparisonParamPositions(p))
			require.Empty(t, PreparedJSONMemberOfParamPositions(p))
		})
	}
}

func TestHasTrailingZeros(t *testing.T) {
	tests := []struct {
		name         string
		value        string
		constScale   int32
		columnScale  int32
		expectResult bool
	}{
		{
			name:         "99.990000000 scale=9 to scale=2 - has trailing zeros",
			value:        "99.990000000",
			constScale:   9,
			columnScale:  2,
			expectResult: true,
		},
		{
			name:         "99.991234567 scale=9 to scale=2 - no trailing zeros",
			value:        "99.991234567",
			constScale:   9,
			columnScale:  2,
			expectResult: false,
		},
		{
			name:         "100.000000000 scale=9 to scale=0 - has trailing zeros",
			value:        "100.000000000",
			constScale:   9,
			columnScale:  0,
			expectResult: true,
		},
		{
			name:         "12.340000000 scale=9 to scale=5 - has trailing zeros",
			value:        "12.340000000",
			constScale:   9,
			columnScale:  5,
			expectResult: true,
		},
		{
			name:         "12.340000001 scale=9 to scale=5 - no trailing zeros",
			value:        "12.340000001",
			constScale:   9,
			columnScale:  5,
			expectResult: false,
		},
		{
			name:         "12.34567 scale=5 to scale=5 - exact match",
			value:        "12.34567",
			constScale:   5,
			columnScale:  5,
			expectResult: false, // constScale <= columnScale, returns false
		},
		{
			name:         "12.34567 scale=5 to scale=10 - column has higher scale",
			value:        "12.34567",
			constScale:   5,
			columnScale:  10,
			expectResult: false, // constScale <= columnScale, returns false
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Parse the decimal value
			dec, _, err := types.Parse128(tt.value)
			require.NoError(t, err)

			// Create constant expression
			constExpr := &plan.Expr{
				Typ: plan.Type{
					Id:    int32(types.T_decimal128),
					Width: 38,
					Scale: tt.constScale,
				},
				Expr: &plan.Expr_Lit{
					Lit: &plan.Literal{
						Isnull: false,
						Value: &plan.Literal_Decimal128Val{
							Decimal128Val: &plan.Decimal128{
								A: int64(dec.B0_63),
								B: int64(dec.B64_127),
							},
						},
					},
				},
			}

			constType := types.Type{
				Oid:   types.T_decimal128,
				Width: 38,
				Scale: tt.constScale,
			}

			// Test hasTrailingZeros
			result := hasTrailingZeros(constExpr, constType, tt.columnScale)

			t.Logf("Value: %s, ConstScale: %d, ColumnScale: %d", tt.value, tt.constScale, tt.columnScale)
			t.Logf("Decimal128: A=%d, B=%d", dec.B0_63, dec.B64_127)
			t.Logf("Expected: %v, Got: %v", tt.expectResult, result)

			require.Equal(t, tt.expectResult, result, "hasTrailingZeros result mismatch")
		})
	}
}

func TestHasTrailingZerosDoesNotUnwrapNonCastFunction(t *testing.T) {
	dec, _, err := types.Parse128("99.990000000")
	require.NoError(t, err)
	constType := types.Type{
		Oid:   types.T_decimal128,
		Width: 38,
		Scale: 9,
	}
	litExpr := &plan.Expr{
		Typ: plan.Type{
			Id:    int32(types.T_decimal128),
			Width: 38,
			Scale: 9,
		},
		Expr: &plan.Expr_Lit{
			Lit: &plan.Literal{
				Value: &plan.Literal_Decimal128Val{
					Decimal128Val: &plan.Decimal128{
						A: int64(dec.B0_63),
						B: int64(dec.B64_127),
					},
				},
			},
		},
	}
	dynamicExpr := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_decimal128), Width: 38, Scale: 9},
		Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 0}},
	}
	nonCastExpr := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_decimal128), Width: 38, Scale: 9},
		Expr: &plan.Expr_F{
			F: &plan.Function{
				Func: &plan.ObjectRef{ObjName: "+"},
				Args: []*plan.Expr{litExpr, dynamicExpr},
			},
		},
	}

	require.False(t, hasTrailingZeros(nonCastExpr, constType, 2),
		"only cast(literal) may expose an inner literal; a literal-first operator is still row-dependent")
}

func TestNormalizePrepareParamRefsIsIdempotentAcrossVisitedAliases(t *testing.T) {
	newParam := func(pos int32) *plan.Expr {
		return &plan.Expr{Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: pos}}}
	}
	window := &plan.Expr{
		Expr: &plan.Expr_W{
			W: &plan.WindowSpec{
				WindowFunc:  newParam(1),
				PartitionBy: []*plan.Expr{newParam(2)},
				OrderBy: []*plan.OrderBySpec{{
					Expr: newParam(3),
				}},
				Frame: &plan.FrameClause{
					Start: &plan.FrameBound{Val: newParam(4)},
					End:   &plan.FrameBound{Val: newParam(5)},
				},
			},
		},
	}
	queryPlan := &plan.Plan{
		Plan: &plan.Plan_Query{
			Query: &plan.Query{
				Steps: []int32{0},
				Nodes: []*plan.Node{{
					ProjectList: []*plan.Expr{window},
					WinSpecList: []*plan.Expr{window},
				}},
			},
		},
	}

	require.NoError(t, NormalizePrepareParamRefs(context.Background(), queryPlan))
	require.Equal(t, []int32{0, 1, 2, 3, 4}, []int32{
		window.GetW().WindowFunc.GetP().Pos,
		window.GetW().PartitionBy[0].GetP().Pos,
		window.GetW().OrderBy[0].Expr.GetP().Pos,
		window.GetW().Frame.Start.Val.GetP().Pos,
		window.GetW().Frame.End.Val.GetP().Pos,
	})
}

func TestNormalizePrepareParamRefsVisitsSubqueryRoots(t *testing.T) {
	param := &plan.Expr{Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 1}}}
	queryPlan := &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{
		Steps: []int32{0},
		Nodes: []*plan.Node{
			{
				NodeId:   0,
				NodeType: plan.Node_PROJECT,
				ProjectList: []*plan.Expr{{Expr: &plan.Expr_Sub{Sub: &plan.SubqueryRef{
					NodeId: 1,
				}}}},
			},
			{
				NodeId:      1,
				NodeType:    plan.Node_PROJECT,
				ProjectList: []*plan.Expr{param},
			},
		},
	}}}

	require.NoError(t, NormalizePrepareParamRefs(context.Background(), queryPlan))
	require.Equal(t, int32(0), param.GetP().Pos)
}

func TestFillValuesOfParamsInPlanDoesNotMutatePreparedPlan(t *testing.T) {
	source := &plan.Expr{Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 1}}}
	binaryLiteral := &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{
		Value: &plan.Literal_Sval{Sval: "AB\x00\x00"},
		IsBin: true,
		Src:   source,
	}}}
	queryPlan := &plan.Plan{
		Plan: &plan.Plan_Query{Query: &plan.Query{
			Steps: []int32{0},
			Nodes: []*plan.Node{{
				NodeType:    plan.Node_VALUE_SCAN,
				ProjectList: []*plan.Expr{{Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}}}},
				Offset:      binaryLiteral,
			}},
		}},
	}

	tests := []struct {
		value string
		isBin bool
	}{
		{value: "AB\x00\x00", isBin: true},
		{value: "text", isBin: false},
		{value: "CD\x00\x00", isBin: true},
	}
	for _, test := range tests {
		filled, err := FillValuesOfParamsInPlan(context.Background(), queryPlan, []any{
			ParamValue{Value: test.value, IsBin: test.isBin},
		})
		require.NoError(t, err)
		literal := filled.GetQuery().Nodes[0].ProjectList[0].GetLit()
		require.NotNil(t, literal)
		require.Equal(t, test.isBin, literal.GetIsBin())
		require.Equal(t, test.value, literal.GetSval())
		require.NotSame(t, queryPlan, filled)
		require.NotNil(t, queryPlan.GetQuery().Nodes[0].ProjectList[0].GetP())
		copiedLiteral := filled.GetQuery().Nodes[0].Offset.GetLit()
		require.True(t, copiedLiteral.GetIsBin())
		require.Equal(t, "AB\x00\x00", copiedLiteral.GetSval())
		require.NotSame(t, source, copiedLiteral.GetSrc())
		require.NotNil(t, binaryLiteral.GetLit().GetSrc().GetP())
	}
}

func TestPreparedWindowArgumentParamPosition(t *testing.T) {
	param := func(pos int32) *plan.Expr {
		return &plan.Expr{Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: pos}}}
	}
	function := func(name string, args ...*plan.Expr) *plan.Expr {
		return &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{ObjName: name},
			Args: args,
		}}}
	}
	literal := &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{
		Value: &plan.Literal_I64Val{I64Val: 1},
	}}}

	tests := []struct {
		name    string
		expr    *plan.Expr
		wantPos int32
		wantOK  bool
	}{
		{name: "direct parameter", expr: param(3), wantPos: 3, wantOK: true},
		{name: "literal", expr: literal},
		{name: "non-cast function", expr: function("abs", param(4))},
		{name: "cast without arguments", expr: function("cast")},
		{name: "cast literal", expr: function("cast", literal)},
		{name: "cast parameter", expr: function("cast", param(5)), wantPos: 5, wantOK: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			pos, ok := preparedWindowArgumentParamPosition(test.expr)
			require.Equal(t, test.wantOK, ok)
			require.Equal(t, test.wantPos, pos)
		})
	}
}

func TestIsPositivePreparedInteger(t *testing.T) {
	tests := []struct {
		name  string
		value any
		want  bool
	}{
		{name: "nil", value: nil},
		{name: "int positive", value: int(1), want: true},
		{name: "int zero", value: int(0)},
		{name: "int8 positive", value: int8(1), want: true},
		{name: "int8 negative", value: int8(-1)},
		{name: "int16 positive", value: int16(1), want: true},
		{name: "int16 zero", value: int16(0)},
		{name: "int32 positive", value: int32(1), want: true},
		{name: "int32 negative", value: int32(-1)},
		{name: "int64 positive", value: int64(1), want: true},
		{name: "int64 zero", value: int64(0)},
		{name: "uint positive", value: uint(1), want: true},
		{name: "uint zero", value: uint(0)},
		{name: "uint8 positive", value: uint8(1), want: true},
		{name: "uint8 zero", value: uint8(0)},
		{name: "uint16 positive", value: uint16(1), want: true},
		{name: "uint16 zero", value: uint16(0)},
		{name: "uint32 positive", value: uint32(1), want: true},
		{name: "uint32 zero", value: uint32(0)},
		{name: "uint64 max int64", value: uint64(math.MaxInt64), want: true},
		{name: "uint64 over int64", value: uint64(math.MaxInt64) + 1},
		{name: "year positive", value: types.MoYear(1), want: true},
		{name: "year zero", value: types.MoYear(0)},
		{
			name:  "binary integer string",
			value: comStmtIntParam(2),
			want:  true,
		},
		{
			name:  "binary integer zero",
			value: comStmtIntParam(0),
		},
		{
			name:  "binary integer negative",
			value: comStmtIntParam(-1),
		},
		{
			name:  "binary integer overflow",
			value: comStmtUintParam(9223372036854775808),
		},
		{
			name: "binary integer malformed",
			value: ParamValue{
				Value:      "2.5",
				SourceType: types.T_int64.ToType(), HasSourceType: true,
			},
		},
		{name: "ordinary string", value: "2"},
		{
			name: "float provenance",
			value: ParamValue{
				Value:      int64(2),
				SourceType: types.T_float64.ToType(), HasSourceType: true,
			},
		},
		{name: "float value", value: float64(2)},
		{name: "boolean value", value: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			require.Equal(t, test.want, isPositivePreparedInteger(test.value))
		})
	}
}

func TestValidatePreparedWindowParamsOriginalDomains(t *testing.T) {
	build := func(t *testing.T, sql string) *plan.Plan {
		t.Helper()
		prepared, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t,
			"prepare window_param from '"+sql+"'")
		require.NoError(t, err)
		queryPlan := prepared.GetDcl().GetPrepare().GetPlan()
		require.NotNil(t, queryPlan)
		return queryPlan
	}

	nthPlan := build(t, "select nth_value(n_nationkey, ?) over (order by n_nationkey) from nation")
	rangePlan := build(t, "select count(*) over (order by n_nationkey range ? preceding) from nation")
	decimalRangePlan := build(t, "select count(*) over (order by cast(n_nationkey as decimal(10,2)) range ? preceding) from nation")
	rowsStartPlan := build(t, "select sum(n_nationkey) over (order by n_nationkey rows ? preceding) from nation")
	rowsEndPlan := build(t, "select sum(n_nationkey) over (order by n_nationkey rows between current row and ? following) from nation")
	decimalParam := func(value string) ParamValue {
		return ParamValue{Value: value, SourceType: decimalParamType(value), HasSourceType: true}
	}

	tests := []struct {
		name      string
		plan      *plan.Plan
		value     any
		wantErr   bool
		wrongArgs bool
	}{
		{name: "nth integer", plan: nthPlan, value: int64(2)},
		{name: "nth dynamic null", plan: nthPlan, value: nil},
		{name: "nth native string integer", plan: nthPlan, value: ParamValue{Value: "2", IsBinaryProtocol: true}},
		{name: "nth SQL string integer", plan: nthPlan, value: ParamValue{Value: "2"}, wantErr: true, wrongArgs: true},
		{name: "nth native decimal", plan: nthPlan, value: ParamValue{Value: "2", IsBinaryProtocol: true, SourceType: decimalParamType("2"), HasSourceType: true}, wantErr: true, wrongArgs: true},
		{name: "nth native string overflow", plan: nthPlan, value: ParamValue{Value: "9223372036854775808", IsBinaryProtocol: true}, wantErr: true, wrongArgs: true},
		{name: "nth native string zero", plan: nthPlan, value: ParamValue{Value: "0", IsBinaryProtocol: true}, wantErr: true, wrongArgs: true},
		{name: "nth native string fraction", plan: nthPlan, value: ParamValue{Value: "2.5", IsBinaryProtocol: true}, wantErr: true, wrongArgs: true},
		{name: "nth zero", plan: nthPlan, value: int64(0), wantErr: true, wrongArgs: true},
		{name: "nth negative", plan: nthPlan, value: int64(-1), wantErr: true, wrongArgs: true},
		{name: "nth fraction", plan: nthPlan, value: float64(2.5), wantErr: true, wrongArgs: true},
		{name: "range negative decimal near zero", plan: rangePlan, value: decimalParam("-0.1"), wantErr: true},
		{name: "range negative decimal string near zero", plan: rangePlan, value: decimalParam("-0.49"), wantErr: true},
		{name: "range negative float near zero", plan: rangePlan, value: float64(-0.49), wantErr: true},
		{name: "range negative integer", plan: rangePlan, value: int64(-1), wantErr: true},
		{name: "range null", plan: rangePlan, value: nil, wantErr: true},
		{name: "range zero", plan: rangePlan, value: int64(0)},
		{name: "range integer", plan: rangePlan, value: int64(1)},
		{name: "decimal range fraction", plan: decimalRangePlan, value: decimalParam("0.5")},
		{name: "decimal range zero", plan: decimalRangePlan, value: decimalParam("0.0")},
		{name: "decimal range negative", plan: decimalRangePlan, value: decimalParam("-0.1"), wantErr: true},
		{name: "rows start fraction", plan: rowsStartPlan, value: decimalParam("2.3"), wantErr: true},
		{name: "rows start float", plan: rowsStartPlan, value: float64(2.3), wantErr: true},
		{name: "rows start null", plan: rowsStartPlan, value: nil, wantErr: true},
		{name: "rows start negative", plan: rowsStartPlan, value: int64(-1), wantErr: true},
		{name: "rows start zero", plan: rowsStartPlan, value: int64(0)},
		{name: "rows start integer", plan: rowsStartPlan, value: int64(2)},
		{name: "rows slash bytes", plan: rowsStartPlan, value: []byte("2/1"), wantErr: true},
		{name: "rows slash fraction", plan: rowsStartPlan, value: "1/2", wantErr: true},
		{name: "rows start slash integer", plan: rowsStartPlan, value: "2/1", wantErr: true},
		{name: "rows start above uint64", plan: rowsStartPlan, value: decimalParam("18446744073709551616"), wantErr: true},
		{name: "rows start huge integer", plan: rowsStartPlan, value: decimalParam("1" + strings.Repeat("0", 1000)), wantErr: true},
		{name: "rows start max uint64", plan: rowsStartPlan, value: decimalParam("18446744073709551615")},
		{name: "rows start decimal exponent", plan: rowsStartPlan, value: decimalParam("2e0")},
		{name: "rows end fraction", plan: rowsEndPlan, value: decimalParam("3.4"), wantErr: true},
		{name: "rows end null", plan: rowsEndPlan, value: nil, wantErr: true},
		{name: "rows end integer", plan: rowsEndPlan, value: int64(2)},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := ValidatePreparedWindowParams(context.Background(), test.plan, []any{test.value})
			if !test.wantErr {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			var moErr *moerr.Error
			require.ErrorAs(t, err, &moErr)
			if test.wrongArgs {
				require.Equal(t, moerr.ER_WRONG_ARGUMENTS, moErr.MySQLCode())
			} else {
				require.Equal(t, moerr.ErrInvalidInput, moErr.ErrorCode())
			}
		})
	}
}

func TestPreparedRuntimeTypeFromString(t *testing.T) {
	largeInteger := strings.Repeat("9", 80)
	decimal256Integer := strings.Repeat("9", 65)
	decimal256Fraction := "." + strings.Repeat("1", 65)
	tests := []struct {
		name  string
		value string
		want  types.T
		ok    bool
	}{
		{name: "empty", value: ""},
		{name: "sign only", value: "+"},
		{name: "negative sign only", value: "-"},
		{name: "positive int", value: "+42", want: types.T_int64, ok: true},
		{name: "negative int", value: "-42", want: types.T_int64, ok: true},
		{name: "minimum int", value: "-9223372036854775808", want: types.T_int64, ok: true},
		{name: "negative overflow", value: "-9223372036854775809"},
		{name: "maximum int", value: "9223372036854775807", want: types.T_int64, ok: true},
		{name: "unsigned int", value: "9223372036854775808", want: types.T_uint64, ok: true},
		{name: "unsigned maximum", value: "18446744073709551615", want: types.T_uint64, ok: true},
		{name: "unsigned overflow", value: largeInteger},
		{name: "decimal64", value: "12.340", want: types.T_decimal64, ok: true},
		{name: "decimal with leading dot", value: ".125", want: types.T_decimal64, ok: true},
		{name: "decimal with trailing dot", value: "12.", want: types.T_decimal64, ok: true},
		{name: "decimal64 exponent", value: "1e3", want: types.T_decimal64, ok: true},
		{name: "signed exponent", value: "1.2E-3", want: types.T_decimal64, ok: true},
		{name: "decimal256 integer", value: decimal256Integer, want: types.T_decimal256, ok: true},
		{name: "decimal256 fraction", value: decimal256Fraction, want: types.T_decimal256, ok: true},
		{name: "invalid exponent", value: "1e+"},
		{name: "invalid mantissa", value: "1.2.3"},
		{name: "decimal overflow integer", value: largeInteger},
		{name: "decimal overflow fraction", value: "." + largeInteger},
		{name: "invalid text", value: "not-a-number"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, ok := PreparedRuntimeTypeFromString(test.value)
			require.Equal(t, test.ok, ok)
			if test.ok {
				require.Equal(t, test.want, got.Oid)
			}
		})
	}
}

func TestPreparedParamValueNumericReprepareType(t *testing.T) {
	decimalType := types.New(types.T_decimal128, 5, 1)
	wideDecimalType := types.New(types.T_decimal256, 65, 30)
	for _, test := range []struct {
		name  string
		value any
		want  types.Type
		ok    bool
	}{
		{name: "runtime integer widens", value: ParamValue{Value: "64", RuntimeType: types.T_int32.ToType(), HasRuntimeType: true}, want: types.T_int64.ToType(), ok: true},
		{name: "unsigned integer preserves sign domain", value: ParamValue{Value: "64", RuntimeType: types.T_uint8.ToType(), HasRuntimeType: true}, want: types.T_uint64.ToType(), ok: true},
		{name: "source decimal gets parameter envelope", value: ParamValue{Value: "64.5", SourceType: decimalType, HasSourceType: true}, want: wideDecimalType, ok: true},
		{name: "integer kind fallback", value: sqlIntParam(64), want: types.T_int64.ToType(), ok: true},
		{name: "malformed integer keeps protocol domain", value: ParamValue{Value: "bad", IsBinaryProtocol: true, RuntimeType: types.T_int64.ToType(), HasRuntimeType: true}, want: types.T_int64.ToType(), ok: true},
		{name: "float kind fallback", value: sqlFloatParam(1.5), want: types.T_float64.ToType(), ok: true},
		{name: "float32 widens", value: ParamValue{Value: "1.5", RuntimeType: types.T_float32.ToType(), HasRuntimeType: true}, want: types.T_float64.ToType(), ok: true},
		{name: "decimal kind gets parameter envelope", value: ParamValue{Value: "1.5", SourceType: decimalParamType("1.5"), HasSourceType: true}, want: wideDecimalType, ok: true},
		{name: "malformed decimal keeps protocol domain", value: ParamValue{Value: "bad", SourceType: decimalParamType("bad"), HasSourceType: true}, want: wideDecimalType, ok: true},
		{name: "boolean becomes integer parameter", value: sqlBoolParam(true), want: types.T_int64.ToType(), ok: true},
		{name: "null has no type", value: ParamValue{RuntimeType: types.T_int64.ToType(), HasRuntimeType: true}},
		{name: "untyped text stays text", value: ParamValue{Value: "64"}},
		{name: "primitive unsigned widens", value: uint16(64), want: types.T_uint64.ToType(), ok: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			got, ok := PreparedParamValueNumericReprepareType(test.value)
			require.Equal(t, test.ok, ok)
			if test.ok {
				require.Equal(t, test.want, got)
			}
		})
	}
}

func TestPreparedSQLExecuteNumericParamExprPreservesSourceDomain(t *testing.T) {
	ctx := context.Background()
	for _, test := range []struct {
		name       string
		value      any
		sourceType types.Type
		wantType   types.T
		wantNil    bool
	}{
		{name: "string uses approximate numeric conversion", value: "2tail",
			sourceType: types.New(types.T_varchar, 5, 0), wantType: types.T_float64},
		{name: "string without numeric prefix keeps existing error path", value: "not-a-number",
			sourceType: types.New(types.T_varchar, 12, 0), wantNil: true},
		{name: "boolean uses integer arithmetic", value: true,
			sourceType: types.T_bool.ToType(), wantType: types.T_int64},
		{name: "bit uses unsigned arithmetic", value: "5",
			sourceType: types.T_bit.ToType(), wantType: types.T_uint64},
		{name: "integer retains exact type", value: int64(5),
			sourceType: types.T_int64.ToType(), wantType: types.T_int64},
		{name: "year retains numeric type", value: int32(2026),
			sourceType: types.T_year.ToType(), wantType: types.T_year},
		{name: "date is not a shared numeric source", value: "2026-08-28",
			sourceType: types.T_date.ToType(), wantNil: true},
		{name: "time is not a shared numeric source", value: "12:34:56.123456",
			sourceType: types.New(types.T_time, 6, 6), wantNil: true},
		{name: "datetime is not a shared numeric source", value: "2026-08-28 12:34:56.123456",
			sourceType: types.New(types.T_datetime, 6, 6), wantNil: true},
		{name: "timestamp is not a shared numeric source", value: "2026-08-28 12:34:56.123456",
			sourceType: types.New(types.T_timestamp, 6, 6), wantNil: true},
		{name: "json is not a shared numeric source", value: "1.6",
			sourceType: types.T_json.ToType(), wantNil: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			expr, err := preparedSQLExecuteNumericParamExpr(
				ctx, test.value, false, test.sourceType)
			require.NoError(t, err)
			if test.wantNil {
				require.Nil(t, expr)
				return
			}
			require.NotNil(t, expr)
			require.Equal(t, int32(test.wantType), expr.Typ.Id)
		})
	}
}

func TestPreparedRuntimeDecimalTypeBoundaries(t *testing.T) {
	for _, digits := range []int{65, 66, 67, 76} {
		value := strings.Repeat("9", digits)
		for _, signed := range []string{value, "-" + value} {
			typ, ok := PreparedRuntimeTypeFromString(signed)
			require.True(t, ok, "digits=%d value=%s", digits, signed)
			require.Equal(t, types.T_decimal256, typ.Oid)
			require.Equal(t, int32(digits), typ.Width)
			require.Zero(t, typ.Scale)
		}
	}
	_, ok := PreparedRuntimeTypeFromString(strings.Repeat("9", 77))
	require.False(t, ok)

	typ, ok := PreparedRuntimeTypeFromString("." + strings.Repeat("0", 75) + "1")
	require.True(t, ok)
	require.Equal(t, types.T_decimal256, typ.Oid)
	require.Equal(t, int32(76), typ.Width)
	require.Equal(t, int32(76), typ.Scale)

	typ, ok = PreparedRuntimeTypeFromString("0.000000000000000000000000000000000001e100")
	require.True(t, ok)
	require.Equal(t, types.T_decimal256, typ.Oid)
	require.Equal(t, int32(65), typ.Width)
	require.Zero(t, typ.Scale)
}

func TestPreparedNumericPrefixTypeFromString(t *testing.T) {
	tests := []struct {
		name      string
		value     string
		wantOID   types.T
		wantWidth int32
		wantScale int32
	}{
		{name: "non numeric is zero", value: "abc", wantOID: types.T_decimal64, wantWidth: 1},
		{name: "empty is zero", value: "  ", wantOID: types.T_decimal64, wantWidth: 1},
		{name: "suffix", value: "12.340tail", wantOID: types.T_decimal64, wantWidth: 4, wantScale: 2},
		{name: "equivalent exponent", value: "1234e-2tail", wantOID: types.T_decimal64, wantWidth: 4, wantScale: 2},
		{
			name:      "decimal128",
			value:     "9007199254740992.0001suffix",
			wantOID:   types.T_decimal128,
			wantWidth: 20,
			wantScale: 4,
		},
		{
			name:      "decimal256",
			value:     strings.Repeat("9", 39) + "." + strings.Repeat("1", 20) + "tail",
			wantOID:   types.T_decimal256,
			wantWidth: 59,
			wantScale: 20,
		},
		{
			name:      "large exponent compensated by fractional digits",
			value:     "0.000000000000000000000000000000000001e100",
			wantOID:   types.T_decimal256,
			wantWidth: 65,
		},
		{name: "positive overflow", value: "1e76", wantOID: types.T_float64},
		{name: "negative overflow", value: "1e-77", wantOID: types.T_float64},
		{name: "huge exponent", value: "1e999999999999suffix", wantOID: types.T_float64},
		{name: "huge negative exponent", value: "1e-999999999999suffix", wantOID: types.T_float64},
		{name: "zero huge exponent", value: "0e999999999999suffix", wantOID: types.T_decimal64, wantWidth: 1},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := PreparedNumericPrefixTypeFromString(test.value)
			require.Equal(t, test.wantOID, got.Oid)
			require.Equal(t, test.wantWidth, got.Width)
			require.Equal(t, test.wantScale, got.Scale)
		})
	}
}

func TestPreparedNumericStringIsComplete(t *testing.T) {
	for _, test := range []struct {
		value string
		want  bool
	}{
		{value: "65.5", want: true},
		{value: " 65.5e0 ", want: true},
		{value: "+1", want: true},
		{value: "65.5xyz", want: false},
		{value: "abc", want: false},
		{value: "1e+", want: false},
	} {
		t.Run(test.value, func(t *testing.T) {
			require.Equal(t, test.want, PreparedNumericStringIsComplete(test.value))
		})
	}
}

func TestPreparedCharSourceTypeFromString(t *testing.T) {
	for _, test := range []struct {
		name      string
		value     string
		want      types.T
		wantExact bool
	}{
		{name: "signed minimum", value: "-9223372036854775808", want: types.T_int64, wantExact: true},
		{name: "unsigned above signed maximum", value: "9223372036854775809", want: types.T_uint64, wantExact: true},
		{name: "fractional text retains truncation", value: "65.5e0", want: types.T_varchar},
		{name: "numeric suffix", value: "65.5xyz", want: types.T_varchar},
		{name: "non-numeric", value: "abc", want: types.T_varchar},
		{name: "decimal overflow falls back to string", value: strings.Repeat("9", 77), want: types.T_varchar},
	} {
		t.Run(test.name, func(t *testing.T) {
			got, exact := PreparedCharSourceTypeFromString(test.value)
			require.Equal(t, test.want, got.Oid)
			require.Equal(t, test.wantExact, exact)
		})
	}
}

func TestPreparedDecimalRuntimeTypePreservesWireDomain(t *testing.T) {
	for _, test := range []struct {
		name      string
		value     string
		wantOID   types.T
		wantWidth int32
		wantScale int32
		wantOK    bool
	}{
		{name: "integer", value: "123", wantOID: types.T_decimal64, wantWidth: 3, wantOK: true},
		{name: "leading zeros", value: "001.20", wantOID: types.T_decimal64, wantWidth: 3, wantScale: 2, wantOK: true},
		{name: "fixed scale zero", value: "0.00", wantOID: types.T_decimal64, wantWidth: 2, wantScale: 2, wantOK: true},
		{name: "exponent zero", value: "0e-30", wantOID: types.T_decimal128, wantWidth: 30, wantScale: 30, wantOK: true},
		{name: "zero positive exponent boundary", value: "0e+77", wantOID: types.T_decimal64, wantWidth: 1, wantOK: true},
		{name: "zero huge positive exponent", value: "000.000e+999999999999999999999", wantOID: types.T_decimal64, wantWidth: 1, wantOK: true},
		{name: "zero negative scale overflow", value: "0e-77"},
		{name: "small exponent", value: "1e-30", wantOID: types.T_decimal128, wantWidth: 30, wantScale: 30, wantOK: true},
		{name: "positive exponent", value: "1.2500e+2", wantOID: types.T_decimal64, wantWidth: 5, wantScale: 2, wantOK: true},
		{name: "decimal256", value: strings.Repeat("9", 75) + ".1", wantOID: types.T_decimal256, wantWidth: 76, wantScale: 1, wantOK: true},
		{name: "width overflow", value: strings.Repeat("9", 77)},
		{name: "scale overflow", value: "1e-77"},
		{name: "invalid", value: "1.2.3"},
	} {
		t.Run(test.name, func(t *testing.T) {
			got, ok := PreparedDecimalRuntimeType(test.value)
			require.Equal(t, test.wantOK, ok)
			if !ok {
				return
			}
			require.Equal(t, test.wantOID, got.Oid)
			require.Equal(t, test.wantWidth, got.Width)
			require.Equal(t, test.wantScale, got.Scale)
		})
	}
}

func TestPreparedDecimalRuntimeDomainsCanonicalMaterialization(t *testing.T) {
	for _, test := range []struct {
		name       string
		value      string
		normalized types.Type
		canonical  string
		visible    types.Type
		exact      bool
	}{
		{
			name: "decimal64 leading zeroes", value: strings.Repeat("0", 100) + "1.0",
			normalized: types.New(types.T_decimal64, 1, 0),
			canonical:  "1", visible: types.New(types.T_decimal64, 2, 1),
		},
		{
			name: "signed exponent", value: "-00012.3400e+2",
			normalized: types.New(types.T_decimal64, 4, 0),
			canonical:  "-1234", visible: types.New(types.T_decimal64, 6, 2), exact: true,
		},
		{
			name: "trailing zeroes fit normalized domain", value: "1.200000000000000000000000000000",
			normalized: types.New(types.T_decimal64, 2, 1),
			canonical:  "12e-1", visible: types.New(types.T_decimal128, 31, 30), exact: true,
		},
		{
			name: "decimal256 leading zeroes", value: strings.Repeat("0", 100) + strings.Repeat("9", 65),
			normalized: types.New(types.T_decimal256, 65, 0),
			canonical:  strings.Repeat("9", 65), visible: types.New(types.T_decimal256, 65, 0),
		},
		{
			name: "huge exponent zero", value: "-000.000e+999999999999999999999",
			normalized: types.New(types.T_decimal64, 1, 0),
			canonical:  "0", visible: types.New(types.T_decimal64, 1, 0),
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			normalized, visible, canonical, ok := PreparedDecimalRuntimeDomains(test.value)
			require.True(t, ok)
			require.Equal(t, test.normalized, normalized)
			require.Equal(t, test.visible, visible)
			require.Equal(t, test.canonical, canonical)
			parse := func(value string, typ types.Type) (any, error) {
				switch typ.Oid {
				case types.T_decimal64:
					parsed, err := types.ParseDecimal64(value, typ.Width, typ.Scale)
					return parsed, err
				case types.T_decimal128:
					parsed, err := types.ParseDecimal128(value, typ.Width, typ.Scale)
					return parsed, err
				case types.T_decimal256:
					parsed, err := types.ParseDecimal256(value, typ.Width, typ.Scale)
					return parsed, err
				default:
					t.Fatalf("unexpected DECIMAL domain %s", typ.Oid)
					return nil, nil
				}
			}
			_, err := parse(canonical, normalized)
			require.NoError(t, err, "canonical must parse in normalized domain")
			canonicalVisible, err := parse(canonical, visible)
			require.NoError(t, err, "canonical must parse in visible domain")
			if test.exact {
				originalVisible, err := parse(test.value, visible)
				require.NoError(t, err)
				require.Equal(t, originalVisible, canonicalVisible,
					"canonical must preserve the visible-domain value and scale")
			}
		})
	}

	redundantTrailingZeros := "90071992547409920001000000000000000000000000000000000000000000000000000000000e-57"
	normalized, visible, canonical, ok := PreparedDecimalRuntimeDomains(redundantTrailingZeros)
	require.True(t, ok)
	require.Equal(t, types.New(types.T_decimal128, 20, 0), normalized)
	require.Equal(t, normalized, visible)
	require.Equal(t, "90071992547409920001", canonical)
	_, err := types.ParseDecimal128(canonical, normalized.Width, normalized.Scale)
	require.NoError(t, err)

	raw := strings.Repeat("0", 100) + "1.0"
	_, visible, canonical, ok = PreparedDecimalRuntimeDomains(raw)
	require.True(t, ok)
	planUnderTest := &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{
		StmtType: plan.Query_SELECT,
		Steps:    []int32{0},
		Nodes: []*plan.Node{{
			NodeType: plan.Node_VALUE_SCAN,
			ProjectList: []*plan.Expr{{
				Typ:  plan.Type{Id: int32(types.T_text)},
				Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}},
			}},
		}},
	}}}
	filled, specialized, err := FillValuesOfParamsInPlanWithSpecialization(
		context.Background(), planUnderTest, []any{ParamValue{
			Value: canonical, RuntimeType: visible, HasRuntimeType: true,
			IsBinaryProtocol: true, RetainParamRef: true,
		}})
	require.NoError(t, err)
	require.True(t, specialized)
	expr := filled.GetQuery().Nodes[0].ProjectList[0]
	require.Equal(t, int32(types.T_decimal64), expr.Typ.Id)
	require.Equal(t, int32(2), expr.Typ.Width)
	require.Equal(t, int32(1), expr.Typ.Scale)
	require.Equal(t, int64(10), expr.GetLit().GetDecimal64Val().A)
	require.Equal(t, int32(0), expr.GetLit().GetSrc().GetP().Pos)
}

// AllocsPerRun counts allocations across the process. Scanning a MiB of
// digits leaves time for background work from earlier tests to affect the
// result, even with GOMAXPROCS=1. Re-run just the current top-level test in
// a fresh process for the allocation check. Keep the value checks in both.
func checkDecimalAllocations(t *testing.T, maxAllocs float64, f func()) {
	t.Helper()
	const child = "MO_DECIMAL_ALLOCATION_TEST"
	if os.Getenv(child) == t.Name() {
		require.LessOrEqual(t, testing.AllocsPerRun(10, f), maxAllocs)
		return
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^"+t.Name()+"$")
	cmd.Env = append(os.Environ(), child+"="+t.Name())
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "isolated allocation check for %s: %s", t.Name(), out)
}

func TestPreparedDecimalRuntimeDomainsTrailingZerosHaveBoundedMaterialization(t *testing.T) {
	const trailingZeroCount = 1 << 20
	value := "1" + strings.Repeat("0", trailingZeroCount) + "e-" + strconv.Itoa(trailingZeroCount)
	normalized, visible, canonical, ok := PreparedDecimalRuntimeDomains(value)
	require.True(t, ok)
	require.Equal(t, types.New(types.T_decimal64, 1, 0), normalized)
	require.Equal(t, normalized, visible)
	require.Equal(t, "1", canonical)
	checkDecimalAllocations(t, 1, func() {
		_, _, canonical, ok := PreparedDecimalRuntimeDomains(value)
		if !ok || canonical != "1" {
			panic("large exact DECIMAL lexeme rejected")
		}
	})
}

func TestPreparedDecimalRuntimeTypesLargeLexemeHasBoundedAllocations(t *testing.T) {
	value := strings.Repeat("0", 1<<20) + "1.0"
	normalized, visible, ok := PreparedDecimalRuntimeTypes(value)
	require.True(t, ok)
	require.Equal(t, types.New(types.T_decimal64, 1, 0), normalized)
	require.Equal(t, types.New(types.T_decimal64, 2, 1), visible)
	checkDecimalAllocations(t, 0, func() {
		_, _, ok := PreparedDecimalRuntimeTypes(value)
		if !ok {
			panic("large valid DECIMAL lexeme rejected")
		}
	})
}

func BenchmarkPreparedDecimalRuntimeTypesLargeLexeme(b *testing.B) {
	value := strings.Repeat("0", 1<<20) + "1.0"
	b.ReportAllocs()
	b.SetBytes(int64(len(value)))
	for b.Loop() {
		_, _, ok := PreparedDecimalRuntimeTypes(value)
		if !ok {
			b.Fatal("large valid DECIMAL lexeme rejected")
		}
	}
}

func BenchmarkPreparedDecimalDomainsAndMaterializationLargeLexeme(b *testing.B) {
	value := strings.Repeat("0", 1<<20) + "1.0"
	ctx := context.Background()
	template := &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{
		StmtType: plan.Query_SELECT,
		Steps:    []int32{0},
		Nodes: []*plan.Node{{
			NodeType: plan.Node_VALUE_SCAN,
			ProjectList: []*plan.Expr{{
				Typ:  plan.Type{Id: int32(types.T_text)},
				Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}},
			}},
		}},
	}}}
	b.ReportAllocs()
	b.SetBytes(int64(len(value)))
	for b.Loop() {
		_, visible, canonical, ok := PreparedDecimalRuntimeDomains(value)
		if !ok {
			b.Fatal("large valid DECIMAL lexeme rejected")
		}
		candidate := DeepCopyPlan(template)
		if _, err := replaceParamVals(ctx, candidate, []any{ParamValue{
			Value: canonical, RuntimeType: visible, HasRuntimeType: true,
			IsBinaryProtocol: true, RetainParamRef: true,
		}}); err != nil {
			b.Fatal(err)
		}
	}
}

func TestPreparedPlanDirectResultParamPositions(t *testing.T) {
	for _, test := range []struct {
		name string
		sql  string
		want []int32
	}{
		{name: "direct", sql: "prepare direct_result from 'select ? as result'", want: []int32{0}},
		{name: "order by", sql: "prepare direct_order from 'select ? as result order by result'", want: []int32{0}},
		{name: "distinct", sql: "prepare direct_distinct from 'select distinct ? as result'", want: []int32{0}},
		{name: "distinct row source", sql: "prepare direct_distinct_rows from 'select distinct ? as result from nation'", want: []int32{0}},
		{name: "union common type control", sql: "prepare direct_union from 'select ? as result union all select 1'"},
		{name: "nested control", sql: "prepare nested_only from 'select abs(?)'"},
		{name: "explicit cast control", sql: "prepare explicit_cast from 'select cast(? as decimal(20, 4))'"},
		{name: "union explicit cast control", sql: "prepare union_explicit_cast from 'select cast(? as decimal(20, 4)) union all select cast(1 as decimal(20, 4))'"},
		{name: "mixed control", sql: "prepare direct_mixed from 'select ? as direct_value, abs(?) as nested_value'", want: []int32{0}},
		{name: "predicate control", sql: "prepare predicate_only from 'select 1 where ? = 1'"},
	} {
		t.Run(test.name, func(t *testing.T) {
			prepared, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, test.sql)
			require.NoError(t, err)
			planUnderTest := prepared.GetDcl().GetPrepare().GetPlan()
			got := PreparedPlanDirectResultParamPositions(planUnderTest)
			require.Equal(t, test.want, got)
		})
	}

	require.Nil(t, PreparedPlanDirectResultParamPositions(nil))
	require.Nil(t, PreparedPlanDirectResultParamPositions(&plan.Plan{
		Plan: &plan.Plan_Query{Query: &plan.Query{StmtType: plan.Query_SELECT}},
	}))
}

func TestPreparedPlanConversionParamPositions(t *testing.T) {
	for _, test := range []struct {
		name string
		sql  string
		want []int32
	}{
		{name: "bin value", sql: "prepare bin_value from 'select bin(?)'", want: []int32{0}},
		{name: "conv value", sql: "prepare conv_value from 'select conv(?, 10, 16)'", want: []int32{0}},
		{name: "multiple values", sql: "prepare multiple_values from 'select bin(?), conv(?, 10, 16)'", want: []int32{0, 1}},
		{name: "no conversion", sql: "prepare no_conversion from 'select abs(?)'", want: nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			prepared, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, test.sql)
			require.NoError(t, err)
			planUnderTest := prepared.GetDcl().GetPrepare().GetPlan()
			require.Equal(t, test.want, PreparedPlanConversionParamPositions(planUnderTest))
		})
	}

	require.Nil(t, PreparedPlanConversionParamPositions(nil))
	require.Nil(t, PreparedPlanConversionParamPositions(&plan.Plan{
		Plan: &plan.Plan_Query{Query: &plan.Query{StmtType: plan.Query_SELECT}},
	}))
}

func TestPreparedPlanInetNtoaParamPositions(t *testing.T) {
	for _, test := range []struct {
		name string
		sql  string
		want []int32
	}{
		{name: "direct", sql: "prepare inet_direct from 'select inet_ntoa(?)'", want: []int32{0}},
		{name: "multiple", sql: "prepare inet_multiple from 'select inet_ntoa(?), inet_ntoa(?)'", want: []int32{0, 1}},
		{name: "nested expression owns its text domain", sql: "prepare inet_nested from 'select inet_ntoa(concat(?))'", want: nil},
		{name: "other function", sql: "prepare inet_other from 'select inet_aton(?)'", want: nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			prepared, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, test.sql)
			require.NoError(t, err)
			planUnderTest := prepared.GetDcl().GetPrepare().GetPlan()
			require.Equal(t, test.want, PreparedPlanInetNtoaParamPositions(planUnderTest))
		})
	}

	require.Nil(t, PreparedPlanInetNtoaParamPositions(nil))
}

func TestPreparedDirectResultSpecializationUpdatesVisibleType(t *testing.T) {
	for _, test := range []struct {
		name string
		sql  string
	}{
		{name: "direct", sql: "prepare runtime_direct from 'select ? as result'"},
		{name: "order by", sql: "prepare runtime_order from 'select ? as result order by result'"},
		{name: "distinct", sql: "prepare runtime_distinct from 'select distinct ? as result'"},
		{name: "distinct row source", sql: "prepare runtime_distinct_rows from 'select distinct ? as result from nation'"},
	} {
		t.Run(test.name, func(t *testing.T) {
			prepared, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, test.sql)
			require.NoError(t, err)
			filled, specialized, err := FillValuesOfParamsInPlanWithSpecialization(
				context.Background(), prepared.GetDcl().GetPrepare().GetPlan(), []any{ParamValue{
					Value: "42", RuntimeType: types.T_int64.ToType(), HasRuntimeType: true,
					IsBinaryProtocol: true, RetainParamRef: true,
				}})
			require.NoError(t, err)
			require.True(t, specialized)
			require.NoError(t, RestorePreparedRuntimeParamRefs(context.Background(), filled))
			columns := GetResultColumnsFromPlan(filled)
			require.NotEmpty(t, columns)
			require.Equal(t, int32(types.T_int64), columns[0].Typ.Id, columns[0].String())
		})
	}
}

func TestPreparedDirectDecimal256RestoresRuntimeParamRef(t *testing.T) {
	original := &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{
		StmtType: plan.Query_SELECT,
		Steps:    []int32{0},
		Nodes: []*plan.Node{{
			NodeType: plan.Node_VALUE_SCAN,
			ProjectList: []*plan.Expr{{
				Typ:  plan.Type{Id: int32(types.T_text)},
				Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}},
			}},
		}},
	}}}
	runtimeType := types.New(types.T_decimal256, 76, 1)
	filled, specialized, err := FillValuesOfParamsInPlanWithSpecialization(
		context.Background(), original, []any{ParamValue{
			Value: strings.Repeat("9", 75) + ".1", RuntimeType: runtimeType,
			HasRuntimeType: true, RetainParamRef: true,
		}})
	require.NoError(t, err)
	require.True(t, specialized)
	project := filled.GetQuery().Nodes[0].ProjectList[0]
	require.NotNil(t, project.GetF(), "Decimal256 must materialize through an explicit cast")
	require.NotNil(t, project.GetF().Args[0].GetLit().GetSrc())

	require.NoError(t, RestorePreparedRuntimeParamRefs(context.Background(), filled))
	project = filled.GetQuery().Nodes[0].ProjectList[0]
	require.Equal(t, int32(types.T_decimal256), project.Typ.Id)
	require.NotNil(t, project.GetF())
	var restoredParam *plan.ParamRef
	require.NoError(t, plan.VisitExprTree(project, func(candidate *plan.Expr) error {
		if restoredParam == nil {
			restoredParam = candidate.GetP()
		}
		return nil
	}))
	require.NotNil(t, restoredParam)
	require.Equal(t, int32(0), restoredParam.Pos)

	prepared, err := runOneStmt(
		NewMockOptimizer(false, newPlanTestProcess(t)), t,
		"prepare decimal256_order from 'select ? as result order by result'")
	require.NoError(t, err)
	filled, specialized, err = FillValuesOfParamsInPlanWithSpecialization(
		context.Background(), prepared.GetDcl().GetPrepare().GetPlan(), []any{ParamValue{
			Value: strings.Repeat("9", 75) + ".1", RuntimeType: runtimeType,
			HasRuntimeType: true, RetainParamRef: true,
		}})
	require.NoError(t, err)
	require.True(t, specialized)
	require.NoError(t, RestorePreparedRuntimeParamRefs(context.Background(), filled))
	columns := GetResultColumnsFromPlan(filled)
	require.NotEmpty(t, columns)
	require.Equal(t, int32(types.T_decimal256), columns[0].Typ.Id)
	require.Equal(t, int32(76), columns[0].Typ.Width)
	require.Equal(t, int32(1), columns[0].Typ.Scale)
}

func TestCheckNoNeedCastAcceptsSameTypeConstantCastOnly(t *testing.T) {
	ctx := context.Background()
	target := types.T_int64.ToType()
	literalCast, err := appendCastBeforeExpr(ctx, makePlan2Int32ConstExprWithType(7), makePlan2Type(&target))
	require.NoError(t, err)
	require.True(t, checkNoNeedCast(context.Background(), target, target, literalCast))

	columnCast, err := appendCastBeforeExpr(ctx, &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_int32)},
		Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 0}},
	}, makePlan2Type(&target))
	require.NoError(t, err)
	require.False(t, checkNoNeedCast(context.Background(), target, target, columnCast))

	uuidType := types.T_uuid.ToType()
	uuidCast, err := appendExplicitCastBeforeExpr(
		ctx,
		makePlan2StringConstExprWithType("00000000-0000-0000-0000-000000000001", false),
		makePlan2Type(&uuidType),
	)
	require.NoError(t, err)
	require.True(t, checkNoNeedCast(context.Background(), uuidType, uuidType, uuidCast), uuidCast.String())
	secondUUIDCast, err := appendExplicitCastBeforeExpr(
		ctx,
		makePlan2StringConstExprWithType("00000000-0000-0000-0000-000000000002", false),
		makePlan2Type(&uuidType),
	)
	require.NoError(t, err)
	uuidColumn := &plan.Expr{
		Typ:  makePlan2Type(&uuidType),
		Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 1}},
	}
	_, err = BindFuncExprImplByPlanExpr(ctx, "in", []*plan.Expr{uuidColumn, {
		Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{uuidCast, secondUUIDCast}}},
	}})
	require.NoError(t, err, "same-type UUID constants must not receive a redundant UUID-to-UUID cast")
}

func TestPreparedDecimalSyntaxHelpers(t *testing.T) {
	for _, test := range []struct {
		value string
		want  bool
	}{
		{value: "", want: false},
		{value: ".", want: false},
		{value: ".1", want: true},
		{value: "1.", want: true},
		{value: "1.2", want: true},
		{value: "1..2", want: false},
		{value: "1a", want: false},
	} {
		require.Equal(t, test.want, isDecimalMantissa(test.value), test.value)
	}
	for _, test := range []struct {
		value string
		want  bool
	}{
		{value: "", want: false},
		{value: "+", want: false},
		{value: "-", want: false},
		{value: "12", want: true},
		{value: "+12", want: true},
		{value: "-12", want: true},
		{value: "1a", want: false},
	} {
		require.Equal(t, test.want, isDecimalExponent(test.value), test.value)
	}
	for _, test := range []struct {
		value string
		want  bool
	}{
		{value: "", want: false},
		{value: ".", want: false},
		{value: "1.", want: true},
		{value: "1e+2", want: true},
		{value: ".1e-2", want: true},
		// This finite value is valid FLOAT64 syntax, but its exponent is
		// outside the Decimal256 domain.  preparedDecimalType must therefore
		// reject it; preparedExponentType below covers the approximate domain.
		{value: "1.7976931348623157e308", want: false},
		{value: "1e309", want: false},
		{value: "1e", want: false},
		{value: "1e+", want: false},
		{value: "1.2.3", want: false},
	} {
		_, ok := preparedDecimalType(test.value)
		require.Equal(t, test.want, ok, test.value)
	}
	for _, test := range []struct {
		value string
		want  bool
	}{
		{value: "1e+2", want: true},
		{value: ".1e-2", want: true},
		{value: "1.7976931348623157e308", want: true},
		{value: "1e309", want: false},
		{value: "1e", want: false},
		{value: "e1", want: false},
		{value: "1ee2", want: false},
		{value: "1eE2", want: false},
	} {
		_, ok := preparedExponentType(test.value)
		require.Equal(t, test.want, ok, test.value)
	}
	require.Equal(t, types.T_float64, preparedNumericComparisonTextType().Oid)
}

func TestPreparedRuntimeParamExprMaterializesRuntimeTypes(t *testing.T) {
	ctx := context.Background()
	tests := []struct {
		name     string
		value    string
		runtime  types.Type
		wantLit  bool
		wantFunc bool
	}{
		{name: "bool", value: "true", runtime: types.T_bool.ToType(), wantLit: true},
		{name: "bool fallback", value: "not-bool", runtime: types.T_bool.ToType(), wantFunc: true},
		{name: "int8", value: "-8", runtime: types.T_int8.ToType(), wantLit: true},
		{name: "int8 fallback", value: "bad", runtime: types.T_int8.ToType(), wantFunc: true},
		{name: "int16", value: "16", runtime: types.T_int16.ToType(), wantLit: true},
		{name: "int16 fallback", value: "bad", runtime: types.T_int16.ToType(), wantFunc: true},
		{name: "int32", value: "32", runtime: types.T_int32.ToType(), wantLit: true},
		{name: "int32 fallback", value: "bad", runtime: types.T_int32.ToType(), wantFunc: true},
		{name: "int64", value: "64", runtime: types.T_int64.ToType(), wantLit: true},
		{name: "int64 fallback", value: "bad", runtime: types.T_int64.ToType(), wantFunc: true},
		{name: "uint8", value: "8", runtime: types.T_uint8.ToType(), wantLit: true},
		{name: "uint8 fallback", value: "bad", runtime: types.T_uint8.ToType(), wantFunc: true},
		{name: "uint16", value: "16", runtime: types.T_uint16.ToType(), wantLit: true},
		{name: "uint16 fallback", value: "bad", runtime: types.T_uint16.ToType(), wantFunc: true},
		{name: "uint32", value: "32", runtime: types.T_uint32.ToType(), wantLit: true},
		{name: "uint32 fallback", value: "bad", runtime: types.T_uint32.ToType(), wantFunc: true},
		{name: "uint64", value: "64", runtime: types.T_uint64.ToType(), wantLit: true},
		{name: "uint64 fallback", value: "bad", runtime: types.T_uint64.ToType(), wantFunc: true},
		{name: "bit", value: "7", runtime: types.T_bit.ToType(), wantLit: true},
		{name: "bit fallback", value: "bad", runtime: types.T_bit.ToType(), wantFunc: true},
		{name: "year", value: "2026", runtime: types.T_year.ToType(), wantLit: true},
		{name: "year fallback", value: "bad", runtime: types.T_year.ToType(), wantFunc: true},
		{name: "float32", value: "1.25", runtime: types.T_float32.ToType(), wantLit: true},
		{name: "float32 fallback", value: "bad", runtime: types.T_float32.ToType(), wantFunc: true},
		{name: "float64", value: "1.25", runtime: types.T_float64.ToType(), wantLit: true},
		{name: "float64 fallback", value: "bad", runtime: types.T_float64.ToType(), wantFunc: true},
		{name: "decimal64", value: "12.34", runtime: types.New(types.T_decimal64, 4, 2), wantLit: true},
		{name: "decimal64 fallback", value: "bad", runtime: types.New(types.T_decimal64, 4, 2), wantFunc: true},
		{name: "decimal128", value: "12.34", runtime: types.New(types.T_decimal128, 20, 2), wantLit: true},
		{name: "decimal128 fallback", value: "bad", runtime: types.New(types.T_decimal128, 20, 2), wantFunc: true},
		{name: "decimal256", value: "12.34", runtime: types.New(types.T_decimal256, 30, 2), wantFunc: true},
		{name: "text", value: "plain text", runtime: types.T_text.ToType(), wantLit: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := preparedRuntimeParamExpr(ctx, test.value, true, test.runtime)
			require.NoError(t, err)
			require.Equal(t, int32(test.runtime.Oid), got.Typ.Id)
			require.Equal(t, test.wantLit, got.GetLit() != nil)
			require.Equal(t, test.wantFunc, got.GetF() != nil)
		})
	}
}

func TestFillValuesOfParamsInPlanRejectsControlStatements(t *testing.T) {
	_, err := FillValuesOfParamsInPlan(context.Background(), &plan.Plan{
		Plan: &plan.Plan_Tcl{Tcl: &plan.TransationControl{}},
	}, nil)
	require.Error(t, err)

	_, err = FillValuesOfParamsInPlan(context.Background(), &plan.Plan{
		Plan: &plan.Plan_Dcl{Dcl: &plan.DataControl{}},
	}, nil)
	require.Error(t, err)
}

func TestValidatePreparedPaginationParams(t *testing.T) {
	buildPreparedPlan := func(t *testing.T, sql string) *plan.Plan {
		t.Helper()
		prepared, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, fmt.Sprintf("prepare stmt1 from '%s'", sql))
		require.NoError(t, err)
		queryPlan := prepared.GetDcl().GetPrepare().GetPlan()
		require.NotNil(t, queryPlan)
		return queryPlan
	}
	assertWrongExecuteArgs := func(t *testing.T, err error) {
		t.Helper()
		require.Error(t, err)
		moErr, ok := err.(*moerr.Error)
		require.True(t, ok)
		require.Equal(t, moerr.ER_WRONG_ARGUMENTS, moErr.MySQLCode())
		require.Equal(t, "Incorrect arguments to EXECUTE", err.Error())
	}

	limitPlan := buildPreparedPlan(t, "select n_nationkey from nation limit ?")
	t.Run("SQL integer source keeps the limit domain", func(t *testing.T) {
		value := sqlIntParam(2)
		require.NoError(t, ValidatePreparedPaginationParams(context.Background(), limitPlan, []any{value}))
		filled := DeepCopyPlan(limitPlan)
		_, err := replaceParamVals(context.Background(), filled, []any{value})
		require.NoError(t, err)
		var limit *plan.Expr
		for _, node := range filled.GetQuery().Nodes {
			if node.Limit != nil {
				limit = node.Limit
				break
			}
		}
		require.NotNil(t, limit)
		require.Equal(t, int32(types.T_uint64), limit.Typ.Id, limit.String())
	})
	for _, test := range []struct {
		name       string
		value      any
		wrongArgs  bool
		outOfRange bool
	}{
		{name: "signed integer", value: int64(2)},
		{name: "unsigned integer", value: uint64(math.MaxUint64)},
		{name: "boolean", value: true},
		{name: "null", value: nil},
		{name: "string", value: "3", wrongArgs: true},
		{name: "float", value: float64(3), wrongArgs: true},
		{name: "decimal", value: types.Decimal64(3), wrongArgs: true},
		{name: "text integer", value: ParamValue{Value: int64(2), SourceType: types.T_int64.ToType(), HasSourceType: true}},
		{name: "binary integer", value: sqlIntParam(2)},
		{name: "binary uint64", value: sqlUintParam(18446744073709551615)},
		{name: "runtime boolean", value: ParamValue{Value: true, SourceType: types.T_bool.ToType(), HasSourceType: true}},
		{name: "binary boolean", value: sqlBoolParam(true)},
		{name: "wrapped text integer", value: ParamValue{Value: "2"}, wrongArgs: true},
		{name: "binary protocol integer text", value: ParamValue{Value: "2", IsBinaryProtocol: true}},
		{name: "binary protocol uint64 text", value: ParamValue{Value: "18446744073709551615", IsBinaryProtocol: true}},
		{name: "binary protocol malformed text", value: ParamValue{Value: "two", IsBinaryProtocol: true}, wrongArgs: true},
		{name: "binary protocol decimal text", value: ParamValue{Value: "2.0", IsBinaryProtocol: true}, wrongArgs: true},
		{name: "binary float", value: sqlFloatParam(2), wrongArgs: true},
		{name: "binary decimal", value: ParamValue{Value: "2", SourceType: decimalParamType("2"), HasSourceType: true}, wrongArgs: true},
		{name: "negative signed", value: int64(-1), outOfRange: true},
		{name: "negative binary", value: sqlIntParam(-1), outOfRange: true},
		{name: "negative binary protocol text", value: ParamValue{Value: "-1", IsBinaryProtocol: true}, outOfRange: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := ValidatePreparedPaginationParams(context.Background(), limitPlan, []any{test.value})
			if test.wrongArgs {
				assertWrongExecuteArgs(t, err)
				return
			}
			if test.outOfRange {
				require.Error(t, err)
				moErr, ok := err.(*moerr.Error)
				require.True(t, ok)
				require.Equal(t, uint16(1690), moErr.MySQLCode())
				require.Equal(t, "22003", moErr.SqlState())
				require.Equal(t, "unsigned integer value is out of range in 'EXECUTE'", err.Error())
				return
			}
			require.NoError(t, err)
		})
	}

	t.Run("offset and parameter positions", func(t *testing.T) {
		for _, sql := range []string{
			"select n_nationkey from nation limit ? offset ?",
			"select n_nationkey from nation limit ?, ?",
		} {
			paginationPlan := buildPreparedPlan(t, sql)
			assertWrongExecuteArgs(t, ValidatePreparedPaginationParams(
				context.Background(), paginationPlan, []any{int64(2), "1"}))
			assertWrongExecuteArgs(t, ValidatePreparedPaginationParams(
				context.Background(), paginationPlan, []any{"1", int64(-1)}))
			err := ValidatePreparedPaginationParams(
				context.Background(), paginationPlan, []any{int64(-1), "1"})
			require.Error(t, err)
			moErr, ok := err.(*moerr.Error)
			require.True(t, ok)
			require.Equal(t, uint16(1690), moErr.MySQLCode())
		}
	})

	t.Run("ctas", func(t *testing.T) {
		ctasPlan := buildPreparedPlan(t, "create table prepared_limit_ctas as select 1 limit ?")
		assertWrongExecuteArgs(t, ValidatePreparedPaginationParams(
			context.Background(), ctasPlan, []any{ParamValue{Value: "1"}}))
	})

	t.Run("ordinary parameter is ignored", func(t *testing.T) {
		ordinaryPlan := buildPreparedPlan(t, "select cast(? as unsigned) from nation limit 1")
		require.NoError(t, ValidatePreparedPaginationParams(
			context.Background(), ordinaryPlan, []any{"3"}))
	})
}

func TestPreparedDirectResultParamUsesRuntimeNumericType(t *testing.T) {
	prepared, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, "prepare stmt1 from 'select ? as result'")
	require.NoError(t, err)
	queryPlan := prepared.GetDcl().GetPrepare().GetPlan()
	require.True(t, PreparedPlanHasDirectResultParams(queryPlan))
	require.Equal(t, []int32{0}, PreparedPlanDirectResultParamPositions(queryPlan))

	functionPrepared, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, "prepare stmt2 from 'select abs(?)'")
	require.NoError(t, err)
	require.False(t, PreparedPlanHasDirectResultParams(functionPrepared.GetDcl().GetPrepare().GetPlan()))
	require.Empty(t, PreparedPlanDirectResultParamPositions(functionPrepared.GetDcl().GetPrepare().GetPlan()))

	filled, err := FillValuesOfParamsInPlan(context.Background(), queryPlan, []any{
		ParamValue{
			Value:          "-42",
			RuntimeType:    types.T_int64.ToType(),
			HasRuntimeType: true,
		},
	})
	require.NoError(t, err)
	root := filled.GetQuery().Nodes[filled.GetQuery().Steps[len(filled.GetQuery().Steps)-1]]
	require.Len(t, root.ProjectList, 1)
	require.Equal(t, int32(types.T_int64), root.ProjectList[0].Typ.Id)
	require.Equal(t, int64(-42), root.ProjectList[0].GetLit().GetI64Val())
}

func TestPreparedDirectResultSpecializationIsPositionScoped(t *testing.T) {
	prepared, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t,
		"prepare stmt_direct_scope from 'select ? as direct_text, ? as direct_number, abs(?) as nested_number'")
	require.NoError(t, err)
	original := prepared.GetDcl().GetPrepare().GetPlan()
	require.Equal(t, []int32{0, 1}, PreparedPlanDirectResultParamPositions(original))
	originalRoot := original.GetQuery().Nodes[original.GetQuery().Steps[len(original.GetQuery().Steps)-1]]
	require.Len(t, originalRoot.ProjectList, 3)
	originalDirectText := originalRoot.ProjectList[0].String()
	originalNested := originalRoot.ProjectList[2].String()

	runtimePlan, specialized, err := FillValuesOfParamsInPlanWithSpecializationAtPositions(
		context.Background(), original, []any{
			ParamValue{Value: "text", IsBinaryProtocol: true},
			ParamValue{Value: "7", RuntimeType: types.T_int64.ToType(), HasRuntimeType: true, IsBinaryProtocol: true},
			ParamValue{Value: "1.25", RuntimeType: types.T_float64.ToType(), HasRuntimeType: true, IsBinaryProtocol: true},
		}, []int32{1})
	require.NoError(t, err)
	require.True(t, specialized)
	runtimeRoot := runtimePlan.GetQuery().Nodes[runtimePlan.GetQuery().Steps[len(runtimePlan.GetQuery().Steps)-1]]
	require.Equal(t, originalDirectText, runtimeRoot.ProjectList[0].String(),
		"a nonnumeric direct result must retain its prepared binding")
	require.Equal(t, int32(types.T_int64), runtimeRoot.ProjectList[1].Typ.Id)
	require.Equal(t, originalNested, runtimeRoot.ProjectList[2].String(),
		"a numeric packet outside the direct result must retain its prepared binding")
}

func TestPreparedDecimalRuntimeType(t *testing.T) {
	for _, test := range []struct {
		name      string
		value     string
		wantType  types.T
		wantWidth int32
		wantScale int32
	}{
		{name: "integral wire decimal", value: "123", wantType: types.T_decimal64, wantWidth: 3},
		{name: "wide wire decimal", value: "123456789012345678901234567890", wantType: types.T_decimal128, wantWidth: 30},
		{name: "small exponent wire decimal", value: "1e-30", wantType: types.T_decimal128, wantWidth: 30, wantScale: 30},
		{name: "fixed scale zero wire decimal", value: "0.00", wantType: types.T_decimal64, wantWidth: 2, wantScale: 2},
		{name: "exponent zero wire decimal", value: "0e-30", wantType: types.T_decimal128, wantWidth: 30, wantScale: 30},
		{name: "large exponent wire decimal", value: "1e+37", wantType: types.T_decimal128, wantWidth: 38},
		{name: "decimal256 boundary", value: "123456789012345678901234567890123456789012345678901234567890123456789012345.1", wantType: types.T_decimal256, wantWidth: 76, wantScale: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			got, ok := PreparedDecimalRuntimeType(test.value)
			require.True(t, ok)
			require.Equal(t, test.wantType, got.Oid)
			require.Equal(t, test.wantWidth, got.Width)
			require.Equal(t, test.wantScale, got.Scale)
		})
	}
}

func TestPreparedRuntimeParamExprMaterializesProtocolTypes(t *testing.T) {
	tests := []struct {
		name       string
		value      string
		runtimeTyp types.Type
		wantLit    func(*plan.Literal) bool
		wantCast   bool
	}{
		{name: "bool", value: "true", runtimeTyp: types.T_bool.ToType(), wantLit: func(l *plan.Literal) bool { _, ok := l.Value.(*plan.Literal_Bval); return l != nil && ok }},
		{name: "bool cast fallback", value: "not-bool", runtimeTyp: types.T_bool.ToType(), wantCast: true, wantLit: func(l *plan.Literal) bool { return l == nil }},
		{name: "int8", value: "-8", runtimeTyp: types.T_int8.ToType(), wantLit: func(l *plan.Literal) bool { _, ok := l.Value.(*plan.Literal_I8Val); return l != nil && ok }},
		{name: "int8 cast fallback", value: "128", runtimeTyp: types.T_int8.ToType(), wantCast: true, wantLit: func(l *plan.Literal) bool { return l == nil }},
		{name: "int16", value: "-16", runtimeTyp: types.T_int16.ToType(), wantLit: func(l *plan.Literal) bool { _, ok := l.Value.(*plan.Literal_I16Val); return l != nil && ok }},
		{name: "int16 cast fallback", value: "32768", runtimeTyp: types.T_int16.ToType(), wantCast: true, wantLit: func(l *plan.Literal) bool { return l == nil }},
		{name: "int32", value: "-32", runtimeTyp: types.T_int32.ToType(), wantLit: func(l *plan.Literal) bool { _, ok := l.Value.(*plan.Literal_I32Val); return l != nil && ok }},
		{name: "int32 cast fallback", value: "2147483648", runtimeTyp: types.T_int32.ToType(), wantCast: true, wantLit: func(l *plan.Literal) bool { return l == nil }},
		{name: "int64", value: "-64", runtimeTyp: types.T_int64.ToType(), wantLit: func(l *plan.Literal) bool { _, ok := l.Value.(*plan.Literal_I64Val); return l != nil && ok }},
		{name: "int64 cast fallback", value: "bad", runtimeTyp: types.T_int64.ToType(), wantCast: true, wantLit: func(l *plan.Literal) bool { return l == nil }},
		{name: "uint8", value: "8", runtimeTyp: types.T_uint8.ToType(), wantLit: func(l *plan.Literal) bool { _, ok := l.Value.(*plan.Literal_U8Val); return l != nil && ok }},
		{name: "uint8 cast fallback", value: "256", runtimeTyp: types.T_uint8.ToType(), wantCast: true, wantLit: func(l *plan.Literal) bool { return l == nil }},
		{name: "uint16", value: "16", runtimeTyp: types.T_uint16.ToType(), wantLit: func(l *plan.Literal) bool { _, ok := l.Value.(*plan.Literal_U16Val); return l != nil && ok }},
		{name: "uint16 cast fallback", value: "bad", runtimeTyp: types.T_uint16.ToType(), wantCast: true, wantLit: func(l *plan.Literal) bool { return l == nil }},
		{name: "uint32", value: "32", runtimeTyp: types.T_uint32.ToType(), wantLit: func(l *plan.Literal) bool { _, ok := l.Value.(*plan.Literal_U32Val); return l != nil && ok }},
		{name: "uint32 cast fallback", value: "bad", runtimeTyp: types.T_uint32.ToType(), wantCast: true, wantLit: func(l *plan.Literal) bool { return l == nil }},
		{name: "uint64", value: "64", runtimeTyp: types.T_uint64.ToType(), wantLit: func(l *plan.Literal) bool { _, ok := l.Value.(*plan.Literal_U64Val); return l != nil && ok }},
		{name: "bit", value: "7", runtimeTyp: types.T_bit.ToType(), wantLit: func(l *plan.Literal) bool { _, ok := l.Value.(*plan.Literal_U64Val); return l != nil && ok }},
		{name: "uint64 cast fallback", value: "bad", runtimeTyp: types.T_uint64.ToType(), wantCast: true, wantLit: func(l *plan.Literal) bool { return l == nil }},
		{name: "year", value: "2026", runtimeTyp: types.T_year.ToType(), wantLit: func(l *plan.Literal) bool { _, ok := l.Value.(*plan.Literal_I32Val); return l != nil && ok }},
		{name: "year cast fallback", value: "bad", runtimeTyp: types.T_year.ToType(), wantCast: true, wantLit: func(l *plan.Literal) bool { return l == nil }},
		{name: "float32", value: "1.25", runtimeTyp: types.T_float32.ToType(), wantLit: func(l *plan.Literal) bool { _, ok := l.Value.(*plan.Literal_Fval); return l != nil && ok }},
		{name: "float32 cast fallback", value: "bad", runtimeTyp: types.T_float32.ToType(), wantCast: true, wantLit: func(l *plan.Literal) bool { return l == nil }},
		{name: "float64", value: "1.25", runtimeTyp: types.T_float64.ToType(), wantLit: func(l *plan.Literal) bool { _, ok := l.Value.(*plan.Literal_Dval); return l != nil && ok }},
		{name: "float64 cast fallback", value: "bad", runtimeTyp: types.T_float64.ToType(), wantCast: true, wantLit: func(l *plan.Literal) bool { return l == nil }},
		{name: "decimal64", value: "12.34", runtimeTyp: types.New(types.T_decimal64, 6, 2), wantLit: func(l *plan.Literal) bool { _, ok := l.Value.(*plan.Literal_Decimal64Val); return l != nil && ok }},
		{name: "decimal64 integral wire value", value: "123", runtimeTyp: types.New(types.T_decimal64, 3, 0), wantLit: func(l *plan.Literal) bool {
			v, ok := l.Value.(*plan.Literal_Decimal64Val)
			return l != nil && ok && v.Decimal64Val.A == 123
		}},
		{name: "decimal64 fixed scale zero", value: "0.00", runtimeTyp: types.New(types.T_decimal64, 2, 2), wantLit: func(l *plan.Literal) bool {
			v, ok := l.Value.(*plan.Literal_Decimal64Val)
			return l != nil && ok && v.Decimal64Val.A == 0
		}},
		{name: "decimal64 inferred", value: "12.34", runtimeTyp: types.New(types.T_decimal64, 0, -1), wantLit: func(l *plan.Literal) bool { _, ok := l.Value.(*plan.Literal_Decimal64Val); return l != nil && ok }},
		{name: "decimal64 cast fallback", value: "bad", runtimeTyp: types.New(types.T_decimal64, 6, 2), wantCast: true, wantLit: func(l *plan.Literal) bool { return l == nil }},
		{name: "decimal128", value: "12.34", runtimeTyp: types.New(types.T_decimal128, 10, 2), wantLit: func(l *plan.Literal) bool { _, ok := l.Value.(*plan.Literal_Decimal128Val); return l != nil && ok }},
		{name: "decimal128 negative exponent", value: "1e-30", runtimeTyp: types.New(types.T_decimal128, 30, 30), wantLit: func(l *plan.Literal) bool {
			v, ok := l.Value.(*plan.Literal_Decimal128Val)
			return l != nil && ok && v.Decimal128Val.A == 1 && v.Decimal128Val.B == 0
		}},
		{name: "decimal128 exponent zero", value: "0e-30", runtimeTyp: types.New(types.T_decimal128, 30, 30), wantLit: func(l *plan.Literal) bool {
			v, ok := l.Value.(*plan.Literal_Decimal128Val)
			return l != nil && ok && v.Decimal128Val.A == 0 && v.Decimal128Val.B == 0
		}},
		{name: "decimal128 inferred", value: "123456789012345678901234567890123456.12", runtimeTyp: types.New(types.T_decimal128, 0, -1), wantLit: func(l *plan.Literal) bool { _, ok := l.Value.(*plan.Literal_Decimal128Val); return l != nil && ok }},
		{name: "decimal128 cast fallback", value: "bad", runtimeTyp: types.New(types.T_decimal128, 10, 2), wantCast: true, wantLit: func(l *plan.Literal) bool { return l == nil }},
		{name: "decimal256 cast", value: "12.34", runtimeTyp: types.New(types.T_decimal256, 20, 2), wantCast: true, wantLit: func(l *plan.Literal) bool { return l == nil }},
		{name: "text", value: "text", runtimeTyp: types.T_text.ToType(), wantLit: func(l *plan.Literal) bool { _, ok := l.Value.(*plan.Literal_Sval); return l != nil && ok }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			expr, err := preparedRuntimeParamExpr(context.Background(), test.value, true, test.runtimeTyp)
			require.NoError(t, err)
			require.NotNil(t, expr)
			require.Equal(t, int32(test.runtimeTyp.Oid), expr.Typ.Id)
			lit := expr.GetLit()
			if test.wantCast {
				require.Nil(t, lit, "expected cast expression")
			} else {
				require.NotNil(t, lit)
				require.True(t, test.wantLit(lit), "unexpected literal form: %T", lit.Value)
			}
		})
	}
}

func TestPreparedPlanHasDirectResultParamsBoundaries(t *testing.T) {
	param := &plan.Expr{Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}}}
	literal := &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{}}}
	makePlan := func(query *plan.Query) *Plan {
		return &Plan{Plan: &plan.Plan_Query{Query: query}}
	}
	tests := []struct {
		name string
		plan *Plan
		want bool
	}{
		{name: "nil", want: false},
		{name: "non-select", plan: makePlan(&plan.Query{StmtType: plan.Query_INSERT}), want: false},
		{name: "no steps", plan: makePlan(&plan.Query{StmtType: plan.Query_SELECT}), want: false},
		{name: "invalid returning step", plan: makePlan(&plan.Query{StmtType: plan.Query_SELECT, Steps: []int32{0}, HasReturning: true, ReturningStep: 2}), want: false},
		{name: "negative node", plan: makePlan(&plan.Query{StmtType: plan.Query_SELECT, Steps: []int32{-1}}), want: false},
		{name: "out of range node", plan: makePlan(&plan.Query{StmtType: plan.Query_SELECT, Steps: []int32{1}, Nodes: []*plan.Node{{}}}), want: false},
		{name: "nil node", plan: makePlan(&plan.Query{StmtType: plan.Query_SELECT, Steps: []int32{0}, Nodes: []*plan.Node{nil}}), want: false},
		{name: "no direct marker", plan: makePlan(&plan.Query{StmtType: plan.Query_SELECT, Steps: []int32{0}, Nodes: []*plan.Node{{ProjectList: []*plan.Expr{nil, literal}}}}), want: false},
		{name: "direct marker", plan: makePlan(&plan.Query{StmtType: plan.Query_SELECT, Steps: []int32{0}, Nodes: []*plan.Node{{ProjectList: []*plan.Expr{literal, param}}}}), want: true},
		{name: "returning marker", plan: makePlan(&plan.Query{StmtType: plan.Query_SELECT, Steps: []int32{0, 1}, HasReturning: true, ReturningStep: 1, Nodes: []*plan.Node{{}, {ProjectList: []*plan.Expr{param}}}}), want: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			require.Equal(t, test.want, PreparedPlanHasDirectResultParams(test.plan))
		})
	}

	for _, test := range []struct {
		name string
		sql  string
		want []int32
	}{
		{name: "order by pass through", sql: "prepare direct_order from 'select ? as result order by result'", want: []int32{0}},
		{name: "distinct pass through", sql: "prepare direct_distinct from 'select distinct ? as result'", want: []int32{0}},
		{name: "union common type owns result", sql: "prepare direct_union from 'select ? as result union all select 1'", want: nil},
		{name: "explicit decimal cast fixes result type", sql: "prepare direct_explicit_decimal from 'select cast(? as decimal(38,9))'", want: nil},
		{name: "explicit integer cast fixes result type", sql: "prepare direct_explicit_integer from 'select cast(? as int)'", want: nil},
		{name: "explicit floating cast fixes result type", sql: "prepare direct_explicit_float from 'select cast(? as double)'", want: nil},
		{name: "explicit cast in union branch fixes result type", sql: "prepare direct_explicit_union from 'select cast(? as int) union all select 1'", want: nil},
		{name: "nested parameter is not direct", sql: "prepare direct_nested from 'select ? as direct_value, abs(?) as nested_value'", want: []int32{0}},
		{name: "numeric function only", sql: "prepare direct_abs from 'select abs(?)'", want: nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			prepared, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, test.sql)
			require.NoError(t, err)
			got := PreparedPlanDirectResultParamPositions(prepared.GetDcl().GetPrepare().GetPlan())
			require.Equal(t, test.want, got)
		})
	}
}

func TestCheckNoNeedCastIntegerLiteralEncodings(t *testing.T) {
	for _, tc := range []struct {
		name   string
		expr   *plan.Expr
		target types.T
		fits   bool
	}{
		{"I8 minimum widens", makePlan2Int8ConstExprWithType(math.MinInt8), types.T_int16, true},
		{"I8 negative to unsigned", makePlan2Int8ConstExprWithType(-1), types.T_uint8, false},
		{"I16 at I8 minimum", makePlan2Int16ConstExprWithType(math.MinInt8), types.T_int8, true},
		{"I16 below I8 minimum", makePlan2Int16ConstExprWithType(math.MinInt8 - 1), types.T_int8, false},
		{"I16 at I8 maximum", makePlan2Int16ConstExprWithType(math.MaxInt8), types.T_int8, true},
		{"I16 above I8 maximum", makePlan2Int16ConstExprWithType(math.MaxInt8 + 1), types.T_int8, false},
		{"I16 positive to unsigned", makePlan2Int16ConstExprWithType(math.MaxUint8), types.T_uint8, true},
		{"I32 at I16 maximum", makePlan2Int32ConstExprWithType(math.MaxInt16), types.T_int16, true},
		{"I32 above I16 maximum", makePlan2Int32ConstExprWithType(math.MaxInt16 + 1), types.T_int16, false},
		{"I32 at I16 minimum", makePlan2Int32ConstExprWithType(math.MinInt16), types.T_int16, true},
		{"I32 below I16 minimum", makePlan2Int32ConstExprWithType(math.MinInt16 - 1), types.T_int16, false},
		{"I64 minimum to unsigned", makePlan2Int64ConstExprWithType(math.MinInt64), types.T_uint64, false},
		{"I64 maximum narrows", makePlan2Int64ConstExprWithType(math.MaxInt64), types.T_int32, false},
		{"U8 widens to signed", makePlan2Uint8ConstExprWithType(math.MaxUint8), types.T_int16, true},
		{"U8 exceeds signed", makePlan2Uint8ConstExprWithType(math.MaxUint8), types.T_int8, false},
		{"U16 at I16 maximum", makePlan2Uint16ConstExprWithType(math.MaxInt16), types.T_int16, true},
		{"U16 exceeds signed", makePlan2Uint16ConstExprWithType(math.MaxInt16 + 1), types.T_int16, false},
		{"U32 at U16 maximum", makePlan2Uint32ConstExprWithType(math.MaxUint16), types.T_uint16, true},
		{"U32 exceeds unsigned", makePlan2Uint32ConstExprWithType(math.MaxUint16 + 1), types.T_uint16, false},
		{"U64 at I64 maximum", makePlan2Uint64ConstExprWithType(math.MaxInt64), types.T_int64, true},
		{"U64 exceeds signed", makePlan2Uint64ConstExprWithType(math.MaxInt64 + 1), types.T_int64, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := DeepCopyExpr(tc.expr)
			require.Equal(t, tc.fits, checkNoNeedCast(context.Background(), makeTypeByPlan2Expr(tc.expr), tc.target.ToType(), tc.expr))
			require.Equal(t, before, tc.expr, "range proof must not mutate the literal")
		})
	}
}

func TestCheckNoNeedCastWithTrailingZeros(t *testing.T) {
	tests := []struct {
		name         string
		constValue   string
		constScale   int32
		columnScale  int32
		expectResult bool
	}{
		{
			name:         "trailing zeros - should not need cast",
			constValue:   "99.990000000",
			constScale:   9,
			columnScale:  2,
			expectResult: true,
		},
		{
			name:         "no trailing zeros - should need cast",
			constValue:   "99.991234567",
			constScale:   9,
			columnScale:  2,
			expectResult: false,
		},
		{
			name:         "exact scale match - should not need cast",
			constValue:   "99.99",
			constScale:   2,
			columnScale:  2,
			expectResult: true,
		},
		{
			name:         "column scale higher - should not need cast",
			constValue:   "99.99",
			constScale:   2,
			columnScale:  5,
			expectResult: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Parse the decimal value
			dec, _, err := types.Parse128(tt.constValue)
			require.NoError(t, err)

			// Create constant expression
			constExpr := &plan.Expr{
				Typ: plan.Type{
					Id:    int32(types.T_decimal128),
					Width: 38,
					Scale: tt.constScale,
				},
				Expr: &plan.Expr_Lit{
					Lit: &plan.Literal{
						Isnull: false,
						Value: &plan.Literal_Decimal128Val{
							Decimal128Val: &plan.Decimal128{
								A: int64(dec.B0_63),
								B: int64(dec.B64_127),
							},
						},
					},
				},
			}

			constType := types.Type{
				Oid:   types.T_decimal128,
				Width: 38,
				Scale: tt.constScale,
			}

			columnType := types.Type{
				Oid:   types.T_decimal128,
				Width: 38,
				Scale: tt.columnScale,
			}

			// Test checkNoNeedCast
			result := checkNoNeedCast(context.Background(), constType, columnType, constExpr)

			t.Logf("ConstValue: %s, ConstScale: %d, ColumnScale: %d", tt.constValue, tt.constScale, tt.columnScale)
			t.Logf("Expected: %v, Got: %v", tt.expectResult, result)

			require.Equal(t, tt.expectResult, result, "checkNoNeedCast result mismatch")
		})
	}
}

// TestCheckNoNeedCastIntIntoDecimalDomain pins the contract behind the
// integer->DECIMAL precision fix (#30367): a constant comparison rewrite may
// only replace `n < 1000` with `n < cast(1000 AS DECIMAL(5,2))` while that
// cast cannot raise the declared-range error enforced by the strict
// integer->decimal conversion. Out-of-domain constants must keep a widened
// plan instead of erroring at execution time.
func TestCheckNoNeedCastIntIntoDecimalDomain(t *testing.T) {
	intLiteral := func(v int64) *plan.Expr {
		return &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_int64)},
			Expr: &plan.Expr_Lit{
				Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: v}},
			},
		}
	}
	uintLiteral := func(v uint64) *plan.Expr {
		return &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_uint64)},
			Expr: &plan.Expr_Lit{
				Lit: &plan.Literal{Value: &plan.Literal_U64Val{U64Val: v}},
			},
		}
	}
	column := func(width, scale int32) types.Type {
		return types.Type{Oid: types.T_decimal64, Width: width, Scale: scale}
	}

	cases := []struct {
		name   string
		expr   *plan.Expr
		column types.Type
		want   bool
	}{
		{"in range below integer capacity", intLiteral(999), column(5, 2), true},
		{"negative in range", intLiteral(-999), column(5, 2), true},
		{"boundary value cannot cram", intLiteral(1000), column(5, 2), false},
		{"negative boundary cannot cram", intLiteral(-1000), column(5, 2), false},
		{"beyond declared integer digits", intLiteral(2000), column(5, 2), false},
		{"only zero fits decimal(2,2)", intLiteral(0), column(2, 2), true},
		{"one exceeds decimal(2,2)", intLiteral(1), column(2, 2), false},
		{"negative one exceeds decimal(2,2)", intLiteral(-1), column(2, 2), false},
		{"scale-free width uses int32 bound", intLiteral(math.MaxInt32), column(18, 0), true},
		{"scale-free width keeps int32 bound", intLiteral(math.MaxInt32 + 1), column(18, 0), false},
		{"synthesized zero width keeps legacy bound", intLiteral(math.MaxInt32), column(0, 0), true},
		{"synthesized zero width rejects beyond legacy bound", intLiteral(math.MaxInt32 + 1), column(0, 0), false},
		{"unsigned in range", uintLiteral(999), column(5, 2), true},
		{"unsigned boundary cannot cram", uintLiteral(1000), column(5, 2), false},
		{"unsigned zero fits decimal(2,2)", uintLiteral(0), column(2, 2), true},
		{"unsigned one exceeds decimal(2,2)", uintLiteral(1), column(2, 2), false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			constT := makeTypeByPlan2Expr(tc.expr)
			require.Equal(t, tc.want, checkNoNeedCast(context.Background(), constT, tc.column, tc.expr))
		})
	}
}

func TestBindFuncExprWithTrailingZeros(t *testing.T) {
	ctx := context.Background()

	tests := []struct {
		name             string
		colScale         int32
		constValue       string
		constScale       int32
		shouldUseColType bool
		description      string
	}{
		{
			name:             "trailing zeros - should use col type",
			colScale:         2,
			constValue:       "99.990000000",
			constScale:       9,
			shouldUseColType: true,
			description:      "99.990000000 has trailing zeros, should use column scale 2",
		},
		// Note: Removed "no trailing zeros - should NOT use col type" test case
		// because it triggers early false detection optimization which returns FALSE directly.
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Logf("Test: %s", tt.description)

			// Create column expression
			colExpr := &plan.Expr{
				Typ: plan.Type{
					Id:    int32(types.T_decimal128),
					Width: 38,
					Scale: tt.colScale,
				},
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: 0,
						ColPos: 0,
					},
				},
			}

			// Parse the constant value
			dec, _, err := types.Parse128(tt.constValue)
			require.NoError(t, err)

			// Create constant expression
			constExpr := &plan.Expr{
				Typ: plan.Type{
					Id:    int32(types.T_decimal128),
					Width: 38,
					Scale: tt.constScale,
				},
				Expr: &plan.Expr_Lit{
					Lit: &plan.Literal{
						Isnull: false,
						Value: &plan.Literal_Decimal128Val{
							Decimal128Val: &plan.Decimal128{
								A: int64(dec.B0_63),
								B: int64(dec.B64_127),
							},
						},
					},
				},
			}

			// Call BindFuncExprImplByPlanExpr
			result, err := BindFuncExprImplByPlanExpr(ctx, "=", []*plan.Expr{colExpr, constExpr})
			require.NoError(t, err)
			require.NotNil(t, result)

			funcExpr := result.GetF()
			require.NotNil(t, funcExpr)

			// Check the scale of the arguments
			leftScale := funcExpr.Args[0].Typ.Scale
			rightScale := funcExpr.Args[1].Typ.Scale

			t.Logf("Input: colScale=%d, constValue=%s, constScale=%d", tt.colScale, tt.constValue, tt.constScale)
			t.Logf("Result: leftScale=%d, rightScale=%d", leftScale, rightScale)

			// Check if cast is present
			leftHasCast := funcExpr.Args[0].GetF() != nil && funcExpr.Args[0].GetF().Func.GetObjName() == "cast"
			rightHasCast := funcExpr.Args[1].GetF() != nil && funcExpr.Args[1].GetF().Func.GetObjName() == "cast"
			t.Logf("Left has cast: %v, Right has cast: %v", leftHasCast, rightHasCast)

			if tt.shouldUseColType {
				// Both should have column's scale (optimization applied)
				require.Equal(t, tt.colScale, leftScale, "Left arg should have col scale")
				require.Equal(t, tt.colScale, rightScale, "Right arg should have col scale")
				t.Logf("✓ Optimization applied: using column scale %d", tt.colScale)
			} else {
				// Should use higher scale (no optimization)
				expectedScale := tt.constScale
				if tt.colScale > tt.constScale {
					expectedScale = tt.colScale
				}
				require.Equal(t, expectedScale, leftScale, "Left arg should have higher scale")
				require.Equal(t, expectedScale, rightScale, "Right arg should have higher scale")
				t.Logf("✓ No optimization: using higher scale %d", expectedScale)
			}
		})
	}
}

// TestDecimal128HasTrailingZeros tests the decimal128HasTrailingZeros function
// specifically for large values that use the high 64 bits
func TestDecimal128HasTrailingZeros(t *testing.T) {
	tests := []struct {
		name           string
		value          string
		constScale     int32
		columnScale    int32
		expectTrailing bool
		description    string
	}{
		{
			name:           "Large value with trailing zeros",
			value:          "12345678901234567890.000000",
			constScale:     6,
			columnScale:    0,
			expectTrailing: true,
			description:    "20-digit integer with 6 trailing zeros",
		},
		{
			name:           "Large value without trailing zeros",
			value:          "12345678901234567890.123456",
			constScale:     6,
			columnScale:    0,
			expectTrailing: false,
			description:    "20-digit value with non-zero fractional part",
		},
		{
			name:           "Large value partial trailing zeros",
			value:          "12345678901234567890.123000",
			constScale:     6,
			columnScale:    3,
			expectTrailing: true,
			description:    "20-digit value with 3 trailing zeros (scale 6 to 3)",
		},
		{
			name:           "Large value partial no trailing zeros",
			value:          "12345678901234567890.123456",
			constScale:     6,
			columnScale:    3,
			expectTrailing: false,
			description:    "20-digit value without trailing zeros (scale 6 to 3)",
		},
		{
			name:           "Max Decimal128 range with trailing zeros",
			value:          "99999999999999999999999999999999.00000",
			constScale:     5,
			columnScale:    0,
			expectTrailing: true,
			description:    "Near max value with trailing zeros",
		},
		{
			name:           "Small value high bits zero",
			value:          "123.000000",
			constScale:     6,
			columnScale:    0,
			expectTrailing: true,
			description:    "Small value (high bits = 0) with trailing zeros",
		},
		{
			name:           "Small value high bits zero no trailing",
			value:          "123.456789",
			constScale:     6,
			columnScale:    0,
			expectTrailing: false,
			description:    "Small value (high bits = 0) without trailing zeros",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dec, _, err := types.Parse128(tt.value)
			require.NoError(t, err)

			t.Logf("Value: %s", tt.value)
			t.Logf("Decimal128: low=%d, high=%d", dec.B0_63, dec.B64_127)
			t.Logf("ConstScale: %d, ColumnScale: %d", tt.constScale, tt.columnScale)

			// Test decimal128HasTrailingZeros directly
			trailingDigits := tt.constScale - tt.columnScale
			result := decimal128HasTrailingZeros(int64(dec.B0_63), int64(dec.B64_127), trailingDigits)

			t.Logf("TrailingDigits: %d, Expected: %v, Got: %v", trailingDigits, tt.expectTrailing, result)
			require.Equal(t, tt.expectTrailing, result, tt.description)

			// Also test through hasTrailingZeros wrapper
			constExpr := &plan.Expr{
				Typ: plan.Type{
					Id:    int32(types.T_decimal128),
					Width: 38,
					Scale: tt.constScale,
				},
				Expr: &plan.Expr_Lit{
					Lit: &plan.Literal{
						Isnull: false,
						Value: &plan.Literal_Decimal128Val{
							Decimal128Val: &plan.Decimal128{
								A: int64(dec.B0_63),
								B: int64(dec.B64_127),
							},
						},
					},
				},
			}

			constType := types.Type{
				Oid:   types.T_decimal128,
				Width: 38,
				Scale: tt.constScale,
			}

			wrapperResult := hasTrailingZeros(constExpr, constType, tt.columnScale)
			require.Equal(t, tt.expectTrailing, wrapperResult, "hasTrailingZeros wrapper result mismatch")
		})
	}
}

func TestDecimal256StringHasTrailingZerosWithoutNarrowing(t *testing.T) {
	for _, tc := range []struct {
		name            string
		value           string
		width           int32
		constScale      int32
		columnScale     int32
		wantTrailing    bool
		wantAlwaysFalse bool
	}{
		{
			name:            "18 digit suffix",
			value:           "12345678901234567890.000000000000000000",
			width:           38,
			constScale:      18,
			columnScale:     0,
			wantTrailing:    true,
			wantAlwaysFalse: false,
		},
		{
			name:            "19 digit suffix",
			value:           "12345678901234567890.0000000000000000000",
			width:           39,
			constScale:      19,
			columnScale:     0,
			wantTrailing:    true,
			wantAlwaysFalse: false,
		},
		{
			name:            "wide suffix",
			value:           "1234567890123456789012345678901234567890.000000000000000000000000000000",
			width:           70,
			constScale:      30,
			columnScale:     0,
			wantTrailing:    true,
			wantAlwaysFalse: false,
		},
		{
			name:            "wide nonzero suffix",
			value:           "12345678901234567890.0000000000000000001",
			width:           39,
			constScale:      19,
			columnScale:     0,
			wantTrailing:    false,
			wantAlwaysFalse: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			constType := types.New(types.T_decimal256, tc.width, tc.constScale)
			constExpr := &plan.Expr{
				Typ: plan.Type{Id: int32(types.T_decimal256), Width: tc.width, Scale: tc.constScale},
				Expr: &plan.Expr_Lit{Lit: &plan.Literal{
					Isnull: false,
					Value:  &plan.Literal_Sval{Sval: tc.value},
				}},
			}

			require.Equal(t, tc.wantTrailing,
				hasTrailingZeros(constExpr, constType, tc.columnScale))
			require.Equal(t, tc.wantAlwaysFalse,
				isDecimalComparisonAlwaysFalseCore(constExpr, constType, tc.columnScale))
		})
	}
}

func TestDecimalTrailingZerosIsSignIndependent(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name         string
		value        string
		wantTrailing bool
		wantProven   bool
	}{
		{
			name:         "positive zero suffix",
			value:        "50.500000",
			wantTrailing: true,
			wantProven:   true,
		},
		{
			name:         "negative zero suffix",
			value:        "-50.500000",
			wantTrailing: true,
			wantProven:   true,
		},
		{
			name:         "positive nonzero suffix",
			value:        "50.500001",
			wantTrailing: false,
			wantProven:   true,
		},
		{
			name:         "negative nonzero suffix",
			value:        "-50.500001",
			wantTrailing: false,
			wantProven:   true,
		},
		{
			name:         "negative wide coefficient",
			value:        "-12345678901234567890.0000000000000000000",
			wantTrailing: true,
			wantProven:   true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			expr, err := makePlan2DecimalExprWithType(ctx, tc.value)
			require.NoError(t, err)
			constType := makeTypeByPlan2Expr(expr)

			gotTrailing, gotProven := decimalTrailingZerosStatus(expr, constType, 2)
			require.Equal(t, tc.wantTrailing, gotTrailing)
			require.Equal(t, tc.wantProven, gotProven)
		})
	}
}

// TestParseHiveOptionKV verifies hive key parsing via Init*Param helper.
// Covers legacy-JSON fallback where Option[] still carries hive_partitioning /
// hive_partition_columns (stripHiveOptionKeys did not run). The key behavior:
// each key's skip-if-set guard must only inspect its own field; otherwise a
// reversed option order silently drops hive_partitioning=true.
func TestParseHiveOptionKV(t *testing.T) {
	t.Run("canonical order applies both", func(t *testing.T) {
		param := &tree.ExternParam{}
		param.Option = []string{
			"hive_partitioning", "true",
			"hive_partition_columns", "year,month",
		}
		for i := 0; i < len(param.Option); i += 2 {
			handled, err := parseHiveOptionKV(param, param.Option[i], param.Option[i+1])
			require.True(t, handled)
			require.NoError(t, err)
		}
		assert.True(t, param.HivePartitioning)
		assert.Equal(t, []string{"year", "month"}, param.HivePartitionCols)
	})

	// Each key's skip-if-set guard must inspect only its own field. A coupled
	// guard that treats non-empty HivePartitionCols as "already handled" would
	// silently drop hive_partitioning=true when cols appeared first in Option[],
	// leaving the table mis-classified as non-hive. Keep this case as a
	// regression for that contract.
	t.Run("reversed order still applies both", func(t *testing.T) {
		param := &tree.ExternParam{}
		param.Option = []string{
			"hive_partition_columns", "year,month",
			"hive_partitioning", "true",
		}
		for i := 0; i < len(param.Option); i += 2 {
			handled, err := parseHiveOptionKV(param, param.Option[i], param.Option[i+1])
			require.True(t, handled, "key=%s", param.Option[i])
			require.NoError(t, err)
		}
		assert.True(t, param.HivePartitioning,
			"hive_partitioning must not be dropped when cols appeared first in Option[]")
		assert.Equal(t, []string{"year", "month"}, param.HivePartitionCols)
	})

	t.Run("pre-populated HivePartitioning is not overwritten", func(t *testing.T) {
		param := &tree.ExternParam{}
		param.HivePartitioning = true
		handled, err := parseHiveOptionKV(param, "hive_partitioning", "false")
		require.True(t, handled)
		require.NoError(t, err)
		assert.True(t, param.HivePartitioning, "skip-if-set must not flip true→false")
	})

	t.Run("pre-populated HivePartitionCols is not overwritten", func(t *testing.T) {
		param := &tree.ExternParam{}
		param.HivePartitionCols = []string{"year"}
		handled, err := parseHiveOptionKV(param, "hive_partition_columns", "month,day")
		require.True(t, handled)
		require.NoError(t, err)
		assert.Equal(t, []string{"year"}, param.HivePartitionCols)
	})

	t.Run("invalid bool value reports error", func(t *testing.T) {
		param := &tree.ExternParam{}
		param.Ctx = context.Background()
		handled, err := parseHiveOptionKV(param, "hive_partitioning", "yes")
		require.True(t, handled)
		require.Error(t, err)
	})

	t.Run("non-hive key returns not-handled", func(t *testing.T) {
		param := &tree.ExternParam{}
		handled, err := parseHiveOptionKV(param, "filepath", "/data/")
		assert.False(t, handled)
		assert.NoError(t, err)
	})

	t.Run("false value", func(t *testing.T) {
		param := &tree.ExternParam{}
		handled, err := parseHiveOptionKV(param, "hive_partitioning", "false")
		require.True(t, handled)
		require.NoError(t, err)
		assert.False(t, param.HivePartitioning)
	})

	t.Run("cols lowercased and trimmed", func(t *testing.T) {
		param := &tree.ExternParam{}
		handled, err := parseHiveOptionKV(param, "hive_partition_columns", "  Year ,  MONTH  , , Day ")
		require.True(t, handled)
		require.NoError(t, err)
		assert.Equal(t, []string{"year", "month", "day"}, param.HivePartitionCols)
	})
}

// -------------------------------------------------------------------------
// Init*Param legacy-JSON hive branches and plain happy paths.
// -------------------------------------------------------------------------

// TestInitInfileParam_Plain exercises the normal option pass-through with
// filepath/format/compression/jsondata so the non-hive arms are covered too.
func TestInitInfileParam_Plain(t *testing.T) {
	param := &tree.ExternParam{}
	param.Option = []string{
		"filepath", "/data/x",
		"compression", "gzip",
		"format", "parquet",
	}
	require.NoError(t, InitInfileParam(param))
	assert.Equal(t, "/data/x", param.Filepath)
	assert.Equal(t, "gzip", param.CompressType)
	assert.Equal(t, "parquet", param.Format)

	// jsonline/jsondata branch
	param = &tree.ExternParam{}
	param.Option = []string{"filepath", "/f", "jsondata", "object"}
	require.NoError(t, InitInfileParam(param))
	assert.Equal(t, "object", param.JsonData)
	assert.Equal(t, "jsonline", param.Format)

	// csv default
	param = &tree.ExternParam{}
	param.Option = []string{"filepath", "/csv"}
	require.NoError(t, InitInfileParam(param))
	assert.Equal(t, "csv", param.Format)

	// the write_file_pattern and comment keys are accepted (no-op on the read
	// init) and the comment value remains retrievable from Option.
	param = &tree.ExternParam{}
	param.Option = []string{"filepath", "/csv", "comment", "REM", "write_file_pattern", "stage://s/p-%U.csv"}
	require.NoError(t, InitInfileParam(param))
	assert.Equal(t, "csv", param.Format)
	assert.Equal(t, "REM", GetCSVComment(param))

	param = &tree.ExternParam{ExParamConst: tree.ExParamConst{Option: []string{
		"filepath", "/data.arrow", "format", "ArRoW", "arrow_container", "FiLe",
	}}}
	require.NoError(t, InitInfileParam(param))
	assert.Equal(t, tree.ARROW, param.Format)
	assert.Equal(t, tree.ARROW_CONTAINER_FILE, param.ArrowContainer)

	param = &tree.ExternParam{ExParamConst: tree.ExParamConst{Option: []string{
		"filepath", "/data.arrow", "format", "arrow",
	}}}
	require.NoError(t, InitInfileParam(param))
	assert.Equal(t, tree.ARROW_CONTAINER_AUTO, param.ArrowContainer)
}

// TestGetCSVComment covers the COMMENT option accessor.
func TestGetCSVComment(t *testing.T) {
	assert.Equal(t, "", GetCSVComment(nil))
	assert.Equal(t, "", GetCSVComment(&tree.ExternParam{}))

	p := &tree.ExternParam{}
	p.Option = []string{"format", "csv", "comment", "#"}
	assert.Equal(t, "#", GetCSVComment(p))

	// case-insensitive key, multi-char value
	p = &tree.ExternParam{}
	p.Option = []string{"COMMENT", "REM"}
	assert.Equal(t, "REM", GetCSVComment(p))

	// absent -> empty (no comment marker)
	p = &tree.ExternParam{}
	p.Option = []string{"format", "csv"}
	assert.Equal(t, "", GetCSVComment(p))
}

// TestInitInfileParam_HiveLegacyOption exercises parseHiveOptionKV via
// InitInfileParam when Option[] still contains hive keys (simulating JSON
// that predates stripHiveOptionKeys).
func TestInitInfileParam_HiveLegacyOption(t *testing.T) {
	param := &tree.ExternParam{}
	param.Ctx = context.Background()
	param.Option = []string{
		"filepath", "/data/",
		"format", "parquet",
		"hive_partitioning", "true",
		"hive_partition_columns", "year,month",
	}
	require.NoError(t, InitInfileParam(param))
	assert.True(t, param.HivePartitioning)
	assert.Equal(t, []string{"year", "month"}, param.HivePartitionCols)
}

func TestInitInfileParam_Errors(t *testing.T) {
	param := &tree.ExternParam{}
	param.Ctx = context.Background()
	// Unknown format
	param.Option = []string{"filepath", "/x", "format", "orc"}
	require.Error(t, InitInfileParam(param))

	// Unknown jsondata
	param = &tree.ExternParam{}
	param.Ctx = context.Background()
	param.Option = []string{"filepath", "/x", "jsondata", "ndjson"}
	require.Error(t, InitInfileParam(param))

	// Missing filepath
	param = &tree.ExternParam{}
	param.Ctx = context.Background()
	param.Option = []string{"format", "parquet"}
	require.Error(t, InitInfileParam(param))

	// jsonline without jsondata
	param = &tree.ExternParam{}
	param.Ctx = context.Background()
	param.Option = []string{"filepath", "/x", "format", "jsonline"}
	require.Error(t, InitInfileParam(param))

	// Unknown keyword
	param = &tree.ExternParam{}
	param.Ctx = context.Background()
	param.Option = []string{"unknown", "val", "filepath", "/x"}
	require.Error(t, InitInfileParam(param))

	// Invalid hive_partitioning value
	param = &tree.ExternParam{}
	param.Ctx = context.Background()
	param.Option = []string{"filepath", "/x", "format", "parquet", "hive_partitioning", "yes"}
	require.Error(t, InitInfileParam(param))

	// Columns with hive_partitioning disabled are rejected after legacy parsing.
	param = &tree.ExternParam{}
	param.Ctx = context.Background()
	param.Option = []string{
		"filepath", "/x",
		"format", "parquet",
		"hive_partitioning", "false",
		"hive_partition_columns", "year",
	}
	err := InitInfileParam(param)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "requires hive_partitioning='true'")
}

// TestInitS3Param_Plain exercises the S3 arm with normal options.
func TestInitS3Param_Plain(t *testing.T) {
	param := &tree.ExternParam{}
	param.Ctx = context.Background()
	param.Option = []string{
		"endpoint", "https://s3.example.com",
		"region", "us-west-2",
		"access_key_id", "AK",
		"secret_access_key", "SK",
		"bucket", "my-bucket",
		"filepath", "sales/",
		"compression", "none",
		"provider", "minio",
		"role_arn", "arn:aws:iam::111:role/R",
		"external_id", "ext",
		"format", "parquet",
	}
	require.NoError(t, InitS3Param(param))
	assert.Equal(t, "https://s3.example.com", param.S3Param.Endpoint)
	assert.Equal(t, "my-bucket", param.S3Param.Bucket)
	assert.Equal(t, "sales/", param.Filepath)
	assert.Equal(t, "parquet", param.Format)

	// jsondata jsonline path
	param = &tree.ExternParam{}
	param.Ctx = context.Background()
	param.Option = []string{"bucket", "b", "jsondata", "array"}
	require.NoError(t, InitS3Param(param))
	assert.Equal(t, "jsonline", param.Format)

	param = &tree.ExternParam{ExParamConst: tree.ExParamConst{Option: []string{
		"bucket", "b", "filepath", "data.arrow", "format", "arrow", "arrow_container", "stream",
	}}}
	require.NoError(t, InitS3Param(param))
	assert.Equal(t, tree.ARROW_CONTAINER_STREAM, param.ArrowContainer)
}

func TestInitS3Param_HiveLegacyOption(t *testing.T) {
	param := &tree.ExternParam{}
	param.Ctx = context.Background()
	param.Option = []string{
		"bucket", "b",
		"format", "parquet",
		"hive_partitioning", "true",
		"hive_partition_columns", "year",
	}
	require.NoError(t, InitS3Param(param))
	assert.True(t, param.HivePartitioning)
	assert.Equal(t, []string{"year"}, param.HivePartitionCols)
}

func TestInitS3Param_Errors(t *testing.T) {
	param := &tree.ExternParam{}
	param.Ctx = context.Background()
	// Bad format
	param.Option = []string{"bucket", "b", "format", "orc"}
	require.Error(t, InitS3Param(param))

	// Bad jsondata
	param = &tree.ExternParam{}
	param.Ctx = context.Background()
	param.Option = []string{"bucket", "b", "jsondata", "bad"}
	require.Error(t, InitS3Param(param))

	// jsonline without jsondata
	param = &tree.ExternParam{}
	param.Ctx = context.Background()
	param.Option = []string{"bucket", "b", "format", "jsonline"}
	require.Error(t, InitS3Param(param))

	// Unknown key
	param = &tree.ExternParam{}
	param.Ctx = context.Background()
	param.Option = []string{"bogus", "x"}
	require.Error(t, InitS3Param(param))

	// Invalid hive_partitioning boolean
	param = &tree.ExternParam{}
	param.Ctx = context.Background()
	param.Option = []string{"bucket", "b", "format", "parquet", "hive_partitioning", "maybe"}
	require.Error(t, InitS3Param(param))

	// Columns with hive_partitioning disabled are rejected after legacy parsing.
	param = &tree.ExternParam{}
	param.Ctx = context.Background()
	param.Option = []string{
		"bucket", "b",
		"format", "parquet",
		"hive_partitioning", "false",
		"hive_partition_columns", "year",
	}
	err := InitS3Param(param)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "requires hive_partitioning='true'")
}

// -------------------------------------------------------------------------
// build_ddl.go hive DDL helpers.
// -------------------------------------------------------------------------

func TestParseHiveOptionsFromRawOptions_AllPaths(t *testing.T) {
	ctx := context.Background()

	// Absent → (false, nil, nil)
	en, cols, err := parseHiveOptionsFromRawOptions(ctx, []string{"filepath", "/x"})
	require.NoError(t, err)
	assert.False(t, en)
	assert.Nil(t, cols)

	// Explicit false → (false, nil, nil)
	en, cols, err = parseHiveOptionsFromRawOptions(ctx, []string{"hive_partitioning", "false"})
	require.NoError(t, err)
	assert.False(t, en)
	assert.Nil(t, cols)

	// Columns without an enabled hive_partitioning flag are inconsistent.
	_, _, err = parseHiveOptionsFromRawOptions(ctx, []string{"hive_partition_columns", "year"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "requires hive_partitioning='true'")

	_, _, err = parseHiveOptionsFromRawOptions(ctx,
		[]string{"hive_partitioning", "false", "hive_partition_columns", "year"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "requires hive_partitioning='true'")

	// Invalid value → error
	_, _, err = parseHiveOptionsFromRawOptions(ctx, []string{"hive_partitioning", "yes"})
	require.Error(t, err)

	// true + empty cols → (true, nil, nil)  (caller enforces non-empty)
	en, cols, err = parseHiveOptionsFromRawOptions(ctx, []string{"hive_partitioning", "true"})
	require.NoError(t, err)
	assert.True(t, en)
	assert.Nil(t, cols)

	// true + cols — trimmed split
	en, cols, err = parseHiveOptionsFromRawOptions(ctx,
		[]string{"hive_partitioning", "TRUE", "hive_partition_columns", " year ,, month "})
	require.NoError(t, err)
	assert.True(t, en)
	assert.Equal(t, []string{"year", "month"}, cols)
}

func TestRejectDuplicateKeys(t *testing.T) {
	ctx := context.Background()
	// No duplicates → nil.
	err := rejectDuplicateKeys(ctx,
		[]string{"format", "parquet", "filepath", "/x"},
		[]string{"format", "filepath"})
	assert.NoError(t, err)

	// Key not in list is tolerated.
	err = rejectDuplicateKeys(ctx,
		[]string{"compression", "gzip", "compression", "none"},
		[]string{"format"})
	assert.NoError(t, err)

	// Duplicate of a watched key → error.
	err = rejectDuplicateKeys(ctx,
		[]string{"format", "parquet", "format", "csv"},
		[]string{"format"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "duplicate option key 'format'")
}

func TestGetRawOption(t *testing.T) {
	opts := []string{"Filepath", "/x", "format", "parquet"}
	assert.Equal(t, "/x", getRawOption(opts, "filepath"))
	assert.Equal(t, "parquet", getRawOption(opts, "format"))
	assert.Equal(t, "", getRawOption(opts, "bucket"))
}

func TestStripHiveOptionKeys(t *testing.T) {
	in := []string{
		"filepath", "/x",
		"hive_partitioning", "true",
		"format", "parquet",
		"hive_partition_columns", "year,month",
		"compression", "gzip",
	}
	out := stripHiveOptionKeys(in)
	assert.Equal(t, []string{
		"filepath", "/x",
		"format", "parquet",
		"compression", "gzip",
	}, out)

	// Idempotent / no hive keys
	in2 := []string{"filepath", "/x", "format", "parquet"}
	assert.Equal(t, in2, stripHiveOptionKeys(in2))

	// All hive keys
	in3 := []string{"hive_partitioning", "true", "hive_partition_columns", "y"}
	assert.Equal(t, []string{}, stripHiveOptionKeys(in3))
}

func TestFindColInTableDefCaseInsensitive(t *testing.T) {
	td := []*plan.ColDef{
		{Name: "year"},
		{Name: "Month"},
		{Name: "Day"},
	}
	got := findColInTableDefCaseInsensitive(td, "YEAR")
	require.NotNil(t, got)
	assert.Equal(t, "year", got.Name)

	got = findColInTableDefCaseInsensitive(td, "month")
	require.NotNil(t, got)
	assert.Equal(t, "Month", got.Name)

	assert.Nil(t, findColInTableDefCaseInsensitive(td, "nonexistent"))
}

// -------------------------------------------------------------------------
// validateAndSetHivePartitionOptions — every branch (happy + negative).
// -------------------------------------------------------------------------

// makeHivePlan builds a minimal plan.CreateTable with the given columns for
// validateAndSetHivePartitionOptions testing.
func makeHivePlan(cols ...*plan.ColDef) *plan.CreateTable {
	return &plan.CreateTable{
		TableDef: &plan.TableDef{Cols: cols},
	}
}

func makeHiveMemoryFS(t *testing.T, paths ...string) fileservice.FileService {
	t.Helper()
	fs, err := fileservice.NewMemoryFS("memory", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	for _, p := range paths {
		require.NoError(t, fs.Write(context.Background(), fileservice.IOVector{
			FilePath: fileservice.JoinPath(fs.Name(), p),
			Entries: []fileservice.IOEntry{{
				Offset: 0,
				Size:   1,
				Data:   []byte("x"),
			}},
		}))
	}
	return fs
}

func TestValidateAndSetHivePartitionOptions_Disabled(t *testing.T) {
	// hive_partitioning absent → returns nil, does not touch stmt.Param.
	stmt := &tree.CreateTable{Param: &tree.ExternParam{}}
	stmt.Param.Option = []string{"filepath", "/x", "format", "parquet"}
	ct := makeHivePlan(&plan.ColDef{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}})
	require.NoError(t, validateAndSetHivePartitionOptions(context.Background(), nil, stmt, ct))
	assert.False(t, stmt.Param.HivePartitioning)
}

func TestValidateAndSetHivePartitionOptions_DisabledWithColumnsRejected(t *testing.T) {
	cases := []struct {
		name string
		opts []string
	}{
		{
			name: "columns without hive_partitioning",
			opts: []string{"filepath", "/x", "format", "parquet", "hive_partition_columns", "year"},
		},
		{
			name: "columns with hive_partitioning false",
			opts: []string{
				"filepath", "/x",
				"format", "parquet",
				"hive_partitioning", "false",
				"hive_partition_columns", "year",
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stmt := &tree.CreateTable{Param: &tree.ExternParam{}}
			stmt.Param.Option = tc.opts
			ct := makeHivePlan(&plan.ColDef{Name: "year", Typ: plan.Type{Id: int32(types.T_int32)}})
			err := validateAndSetHivePartitionOptions(context.Background(), nil, stmt, ct)
			require.Error(t, err)
			assert.Contains(t, err.Error(), "requires hive_partitioning='true'")
		})
	}
}

func TestValidateAndSetHivePartitionOptions_HappyPath(t *testing.T) {
	stmt := &tree.CreateTable{Param: &tree.ExternParam{}}
	stmt.Param.Option = []string{
		"filepath", "/data/",
		"format", "parquet",
		"hive_partitioning", "true",
		"hive_partition_columns", "Year",
	}
	ct := makeHivePlan(
		&plan.ColDef{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}},
		&plan.ColDef{
			Name:    "year",
			Typ:     plan.Type{Id: int32(types.T_int32)},
			Default: &plan.Default{NullAbility: true},
		},
	)
	require.NoError(t, validateAndSetHivePartitionOptions(context.Background(), nil, stmt, ct))
	assert.True(t, stmt.Param.HivePartitioning)
	assert.Equal(t, []string{"year"}, stmt.Param.HivePartitionCols)
	require.Equal(t, 1, len(stmt.Param.HivePartitionColTypes))
	assert.Equal(t, int32(types.T_int32), stmt.Param.HivePartitionColTypes[0].Id)
	assert.True(t, stmt.Param.HivePartitionColTypes[0].NullAbility)
	// Option[] should be stripped of hive keys.
	for i := 0; i < len(stmt.Param.Option); i += 2 {
		assert.NotEqual(t, "hive_partitioning", stmt.Param.Option[i])
		assert.NotEqual(t, "hive_partition_columns", stmt.Param.Option[i])
	}
}

func TestValidateAndSetHivePartitionOptions_MissingColsAutoInferenceNoHiveDirs(t *testing.T) {
	stmt := &tree.CreateTable{Param: &tree.ExternParam{}}
	stmt.Param.Filepath = fileservice.JoinPath("memory", "data")
	stmt.Param.FileService = makeHiveMemoryFS(t, "data/plain/file.parquet")
	stmt.Param.Option = []string{"filepath", stmt.Param.Filepath, "format", "parquet", "hive_partitioning", "true"}
	ct := makeHivePlan()
	err := validateAndSetHivePartitionOptions(context.Background(), hiveInferenceProcess(t), stmt, ct)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "auto inference found no hive-style partition directories")
}

func TestValidateAndSetHivePartitionOptions_AutoInference(t *testing.T) {
	stmt := &tree.CreateTable{Param: &tree.ExternParam{}}
	stmt.Param.Filepath = fileservice.JoinPath("memory", "data")
	stmt.Param.FileService = makeHiveMemoryFS(t,
		"data/year=2024/month=01/f.parquet",
		"data/year=2025/month=02/f.parquet",
		"data/_SUCCESS",
	)
	stmt.Param.Option = []string{"filepath", stmt.Param.Filepath, "format", "parquet", "hive_partitioning", "true"}
	ct := makeHivePlan(
		&plan.ColDef{Name: "year", Typ: plan.Type{Id: int32(types.T_int32)}},
		&plan.ColDef{Name: "month", Typ: plan.Type{Id: int32(types.T_int32)}},
	)

	require.NoError(t, validateAndSetHivePartitionOptions(context.Background(), hiveInferenceProcess(t), stmt, ct))
	assert.True(t, stmt.Param.HivePartitioning)
	assert.Equal(t, []string{"year", "month"}, stmt.Param.HivePartitionCols)
	require.Equal(t, 2, len(stmt.Param.HivePartitionColTypes))
	assert.Equal(t, int32(types.T_int32), stmt.Param.HivePartitionColTypes[0].Id)
	for i := 0; i < len(stmt.Param.Option); i += 2 {
		assert.NotEqual(t, "hive_partitioning", stmt.Param.Option[i])
		assert.NotEqual(t, "hive_partition_columns", stmt.Param.Option[i])
	}
}

func TestValidateAndSetHivePartitionOptions_AutoInferenceFromRawFilepath(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "year=2024"), 0755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "year=2024", "f.parquet"), []byte("x"), 0644))

	stmt := &tree.CreateTable{Param: &tree.ExternParam{}}
	stmt.Param.Option = []string{"filepath", dir, "format", "parquet", "hive_partitioning", "true"}
	ct := makeHivePlan(&plan.ColDef{Name: "year", Typ: plan.Type{Id: int32(types.T_int32)}})

	require.NoError(t, validateAndSetHivePartitionOptions(context.Background(), hiveInferenceProcess(t), stmt, ct))
	assert.Equal(t, dir, stmt.Param.Filepath)
	assert.Equal(t, []string{"year"}, stmt.Param.HivePartitionCols)
}

func TestValidateAndSetHivePartitionOptions_AutoInferenceExplicitAuto(t *testing.T) {
	stmt := &tree.CreateTable{Param: &tree.ExternParam{}}
	stmt.Param.Filepath = fileservice.JoinPath("memory", "data")
	stmt.Param.FileService = makeHiveMemoryFS(t, "data/Year=2024/f.parquet")
	stmt.Param.Option = []string{
		"filepath", stmt.Param.Filepath,
		"format", "parquet",
		"hive_partitioning", "true",
		"hive_partition_columns", "auto",
	}
	ct := makeHivePlan(&plan.ColDef{Name: "year", Typ: plan.Type{Id: int32(types.T_int32)}})

	require.NoError(t, validateAndSetHivePartitionOptions(context.Background(), hiveInferenceProcess(t), stmt, ct))
	assert.Equal(t, []string{"year"}, stmt.Param.HivePartitionCols)
}

func TestValidateAndSetHivePartitionOptions_AutoInferenceMixedKeys(t *testing.T) {
	stmt := &tree.CreateTable{Param: &tree.ExternParam{}}
	stmt.Param.Filepath = fileservice.JoinPath("memory", "data")
	stmt.Param.FileService = makeHiveMemoryFS(t,
		"data/year=2024/f.parquet",
		"data/dt=2025/f.parquet",
	)
	stmt.Param.Option = []string{"filepath", stmt.Param.Filepath, "format", "parquet", "hive_partitioning", "true"}
	ct := makeHivePlan(
		&plan.ColDef{Name: "year", Typ: plan.Type{Id: int32(types.T_int32)}},
		&plan.ColDef{Name: "dt", Typ: plan.Type{Id: int32(types.T_int32)}},
	)

	err := validateAndSetHivePartitionOptions(context.Background(), hiveInferenceProcess(t), stmt, ct)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "mixed keys")
}

func TestValidateAndSetHivePartitionOptions_AutoInferenceUndeclaredColumn(t *testing.T) {
	stmt := &tree.CreateTable{Param: &tree.ExternParam{}}
	stmt.Param.Filepath = fileservice.JoinPath("memory", "data")
	stmt.Param.FileService = makeHiveMemoryFS(t, "data/year=2024/f.parquet")
	stmt.Param.Option = []string{"filepath", stmt.Param.Filepath, "format", "parquet", "hive_partitioning", "true"}
	ct := makeHivePlan(&plan.ColDef{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}})

	err := validateAndSetHivePartitionOptions(context.Background(), hiveInferenceProcess(t), stmt, ct)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "partition column 'year' not found")
}

func TestValidateAndSetHivePartitionOptions_AutoInferenceMaxListCalls(t *testing.T) {
	paths := make([]string, 0, hivePartitionInferMaxSampleDirs)
	for i := 0; i < hivePartitionInferMaxSampleDirs; i++ {
		paths = append(paths, fmt.Sprintf("data/year=%04d/month=01/f.parquet", i))
	}
	stmt := &tree.CreateTable{Param: &tree.ExternParam{}}
	stmt.Param.Filepath = fileservice.JoinPath("memory", "data")
	stmt.Param.FileService = makeHiveMemoryFS(t, paths...)
	stmt.Param.Option = []string{"filepath", stmt.Param.Filepath, "format", "parquet", "hive_partitioning", "true"}
	ct := makeHivePlan(
		&plan.ColDef{Name: "year", Typ: plan.Type{Id: int32(types.T_int32)}},
		&plan.ColDef{Name: "month", Typ: plan.Type{Id: int32(types.T_int32)}},
	)

	err := validateAndSetHivePartitionOptions(context.Background(), hiveInferenceProcess(t), stmt, ct)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "auto inference exceeded")
	assert.Contains(t, err.Error(), "specify hive_partition_columns explicitly")
}

func TestPrepareHiveInferenceParamS3Backfill(t *testing.T) {
	param := &tree.ExternParam{ExParamConst: tree.ExParamConst{ScanType: tree.S3}}
	options := []string{
		"filepath", "s3://bucket/prefix/",
		"format", "PARQUET",
		"endpoint", "https://s3.example.com",
		"region", "us-west-2",
		"access_key_id", "ak",
		"secret_access_key", "sk",
		"bucket", "bucket",
		"provider", "minio",
		"role_arn", "role",
		"external_id", "external",
	}

	prepareHiveInferenceParam(param, options)

	assert.Equal(t, "s3://bucket/prefix/", param.Filepath)
	assert.Equal(t, "parquet", param.Format)
	require.NotNil(t, param.S3Param)
	assert.Equal(t, "https://s3.example.com", param.S3Param.Endpoint)
	assert.Equal(t, "us-west-2", param.S3Param.Region)
	assert.Equal(t, "ak", param.S3Param.APIKey)
	assert.Equal(t, "sk", param.S3Param.APISecret)
	assert.Equal(t, "bucket", param.S3Param.Bucket)
	assert.Equal(t, "minio", param.S3Param.Provider)
	assert.Equal(t, "role", param.S3Param.RoleArn)
	assert.Equal(t, "external", param.S3Param.ExternalId)

	prepareHiveInferenceParam(param, []string{
		"filepath", "other",
		"format", "csv",
		"endpoint", "changed",
		"region", "changed",
		"access_key_id", "changed",
		"secret_access_key", "changed",
		"bucket", "changed",
		"provider", "changed",
		"role_arn", "changed",
		"external_id", "changed",
	})
	assert.Equal(t, "s3://bucket/prefix/", param.Filepath)
	assert.Equal(t, "parquet", param.Format)
	assert.Equal(t, "https://s3.example.com", param.S3Param.Endpoint)
	assert.Equal(t, "ak", param.S3Param.APIKey)

	local := &tree.ExternParam{}
	prepareHiveInferenceParam(local, []string{"filepath", "/data", "format", "PARQUET"})
	assert.Equal(t, "/data", local.Filepath)
	assert.Equal(t, "parquet", local.Format)
	assert.Nil(t, local.S3Param)
}

func TestHiveInferencePathHelpersCoverage(t *testing.T) {
	assert.Equal(t, "etl:/tmp/data", normalizeHiveInferPath(" etl:/tmp/data/ "))
	assert.Equal(t, "svc:arg/data", normalizeHiveInferPath("svc:arg/data"))
	assert.Equal(t, "/warehouse/table", normalizeHiveInferPath("warehouse/table"))

	assert.Equal(t, "root", deriveHiveInferReadPath("/warehouse/table", "root", "/warehouse/table"))
	assert.Equal(t, "/outside", deriveHiveInferReadPath("/warehouse/table", "root", "/outside"))
	assert.Equal(t, "year=2024", deriveHiveInferReadPath("/warehouse/table", ".", "/warehouse/table/year=2024"))
	assert.Equal(t, "root/year=2024/month=01", deriveHiveInferReadPath("/warehouse/table", "root", "/warehouse/table/year=2024/month=01"))
	assert.Equal(t, "year=2024", deriveHiveInferReadPath("/warehouse/table", "", "/warehouse/table/year=2024"))

	key, isHive, err := parseHiveInferSegmentKey("Year=2024")
	require.NoError(t, err)
	assert.True(t, isHive)
	assert.Equal(t, "year", key)

	key, isHive, err = parseHiveInferSegmentKey("plain")
	require.NoError(t, err)
	assert.False(t, isHive)
	assert.Empty(t, key)

	for _, segment := range []string{".=x", "..=x", "bad-key=x"} {
		_, isHive, err = parseHiveInferSegmentKey(segment)
		require.Error(t, err)
		assert.True(t, isHive)
	}

	assert.True(t, isHiveInferHidden(".spark"))
	assert.True(t, isHiveInferHidden("_temporary"))
	assert.False(t, isHiveInferHidden("year=2024"))
}

func TestHivePartitionCatalogRoundTripUsesPersistedInference(t *testing.T) {
	param := &tree.ExternParam{
		ExParamConst: tree.ExParamConst{
			ScanType:          tree.INFILE,
			Filepath:          "/unreachable/external/root",
			Format:            "parquet",
			HivePartitioning:  true,
			HivePartitionCols: []string{"year", "month"},
			HivePartitionColTypes: []tree.HivePartColType{
				{Id: int32(types.T_int32), NullAbility: true},
				{Id: int32(types.T_varchar), Width: 2, NullAbility: true},
			},
		},
	}

	data, err := json.Marshal(param)
	require.NoError(t, err)
	var restored tree.ExternParam
	require.NoError(t, json.Unmarshal(data, &restored))

	assert.True(t, restored.HivePartitioning)
	assert.Equal(t, []string{"year", "month"}, restored.HivePartitionCols)
	require.Len(t, restored.HivePartitionColTypes, 2)
	assert.Equal(t, int32(types.T_int32), restored.HivePartitionColTypes[0].Id)
	assert.Equal(t, int32(types.T_varchar), restored.HivePartitionColTypes[1].Id)
	assert.Equal(t, int32(2), restored.HivePartitionColTypes[1].Width)
}

func TestValidateAndSetHivePartitionOptions_DuplicateHiveKey(t *testing.T) {
	stmt := &tree.CreateTable{Param: &tree.ExternParam{}}
	stmt.Param.Option = []string{
		"hive_partitioning", "true",
		"hive_partitioning", "false",
		"hive_partition_columns", "year",
	}
	ct := makeHivePlan()
	err := validateAndSetHivePartitionOptions(context.Background(), nil, stmt, ct)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "duplicate option key")
}

func TestValidateAndSetHivePartitionOptions_DuplicateFormat(t *testing.T) {
	stmt := &tree.CreateTable{Param: &tree.ExternParam{}}
	stmt.Param.Option = []string{
		"format", "parquet",
		"format", "csv",
		"hive_partitioning", "true",
		"hive_partition_columns", "year",
	}
	ct := makeHivePlan(&plan.ColDef{Name: "year", Typ: plan.Type{Id: int32(types.T_int32)}})
	err := validateAndSetHivePartitionOptions(context.Background(), nil, stmt, ct)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "duplicate option key 'format'")
}

func TestValidateAndSetHivePartitionOptions_NonParquetFormat(t *testing.T) {
	stmt := &tree.CreateTable{Param: &tree.ExternParam{}}
	stmt.Param.Option = []string{
		"format", "csv",
		"hive_partitioning", "true",
		"hive_partition_columns", "year",
	}
	ct := makeHivePlan(&plan.ColDef{Name: "year", Typ: plan.Type{Id: int32(types.T_int32)}})
	err := validateAndSetHivePartitionOptions(context.Background(), nil, stmt, ct)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "only supports format='parquet'")
}

func TestValidateAndSetHivePartitionOptions_StageFilepath(t *testing.T) {
	stmt := &tree.CreateTable{Param: &tree.ExternParam{}}
	stmt.Param.Option = []string{
		"filepath", "stage://mystage/data/",
		"format", "parquet",
		"hive_partitioning", "true",
		"hive_partition_columns", "year",
	}
	ct := makeHivePlan(&plan.ColDef{Name: "year", Typ: plan.Type{Id: int32(types.T_int32)}})
	ctx := defines.AttachAccountId(context.Background(), 42)
	proc := process.NewTopProcess(ctx, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	u, err := url.Parse("s3://warehouse/policy/")
	require.NoError(t, err)
	proc.GetStageCache().Set("mystage", stage.StageDef{Name: "mystage", Url: u, Credentials: map[string]string{
		stage.PARAMKEY_AWS_KEY_ID: "worker-test-key", stage.PARAMKEY_AWS_SECRET_KEY: "worker-test-secret",
		stage.PARAMKEY_AWS_REGION: "region", stage.PARAMKEY_ENDPOINT: "endpoint",
	}})
	require.NoError(t, validateAndSetHivePartitionOptions(ctx, proc, stmt, ct))
	require.Nil(t, stmt.Param.S3Param)
	raw, err := marshalExternalTableParam(stmt.Param)
	require.NoError(t, err)
	require.Contains(t, raw, "stage://mystage/data/")
	require.NotContains(t, raw, "worker-test")
	var param tree.ExternParam
	require.NoError(t, json.Unmarshal([]byte(raw), &param))
	param.Ctx = ctx
	require.NoError(t, InitInfileOrStageParam(&param, proc))
	require.Equal(t, "/policy/data/", param.Filepath)
	require.Equal(t, "warehouse", param.S3Param.Bucket)
	other := process.NewTopProcess(defines.AttachAccountId(ctx, 88), nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	require.ErrorContains(t, InitInfileOrStageParam(&param, other), "different account")
}

func TestValidateAndSetHivePartitionOptions_StageNameSet(t *testing.T) {
	stmt := &tree.CreateTable{Param: &tree.ExternParam{}}
	stmt.Param.StageName = "mystage"
	stmt.Param.Option = []string{
		"format", "parquet",
		"hive_partitioning", "true",
		"hive_partition_columns", "year",
	}
	ct := makeHivePlan(&plan.ColDef{Name: "year", Typ: plan.Type{Id: int32(types.T_int32)}})
	err := validateAndSetHivePartitionOptions(context.Background(), nil, stmt, ct)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "does not support stage external tables")
}

func TestValidateAndSetHivePartitionOptions_ColumnNotFound(t *testing.T) {
	stmt := &tree.CreateTable{Param: &tree.ExternParam{}}
	stmt.Param.Option = []string{
		"format", "parquet",
		"hive_partitioning", "true",
		"hive_partition_columns", "year",
	}
	ct := makeHivePlan(&plan.ColDef{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}})
	err := validateAndSetHivePartitionOptions(context.Background(), nil, stmt, ct)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not found in table columns")
}

func TestValidateAndSetHivePartitionOptions_HiddenColumn(t *testing.T) {
	stmt := &tree.CreateTable{Param: &tree.ExternParam{}}
	stmt.Param.Option = []string{
		"format", "parquet",
		"hive_partitioning", "true",
		"hive_partition_columns", "year",
	}
	ct := makeHivePlan(&plan.ColDef{Name: "year", Typ: plan.Type{Id: int32(types.T_int32)}, Hidden: true})
	err := validateAndSetHivePartitionOptions(context.Background(), nil, stmt, ct)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "cannot be a hidden column")
}

func TestValidateAndSetHivePartitionOptions_GeneratedColumn(t *testing.T) {
	stmt := &tree.CreateTable{Param: &tree.ExternParam{}}
	stmt.Param.Option = []string{
		"format", "parquet",
		"hive_partitioning", "true",
		"hive_partition_columns", "year",
	}
	ct := makeHivePlan(&plan.ColDef{
		Name:         "year",
		Typ:          plan.Type{Id: int32(types.T_int32)},
		GeneratedCol: &plan.GeneratedCol{},
	})
	err := validateAndSetHivePartitionOptions(context.Background(), nil, stmt, ct)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "cannot be a generated column")
}

func TestValidateAndSetHivePartitionOptions_VectorType(t *testing.T) {
	stmt := &tree.CreateTable{Param: &tree.ExternParam{}}
	stmt.Param.Option = []string{
		"format", "parquet",
		"hive_partitioning", "true",
		"hive_partition_columns", "emb",
	}
	ct := makeHivePlan(&plan.ColDef{Name: "emb", Typ: plan.Type{Id: int32(types.T_array_float32)}})
	err := validateAndSetHivePartitionOptions(context.Background(), nil, stmt, ct)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "cannot be a VECTOR type")

	ct = makeHivePlan(&plan.ColDef{Name: "emb", Typ: plan.Type{Id: int32(types.T_array_float64)}})
	err = validateAndSetHivePartitionOptions(context.Background(), nil, stmt, ct)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "cannot be a VECTOR type")
}

func TestValidateAndSetHivePartitionOptions_DuplicatePartitionColumn(t *testing.T) {
	stmt := &tree.CreateTable{Param: &tree.ExternParam{}}
	stmt.Param.Option = []string{
		"format", "parquet",
		"hive_partitioning", "true",
		"hive_partition_columns", "year,year",
	}
	ct := makeHivePlan(&plan.ColDef{Name: "year", Typ: plan.Type{Id: int32(types.T_int32)}})
	err := validateAndSetHivePartitionOptions(context.Background(), nil, stmt, ct)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "duplicate partition column")
}

func TestValidateAndSetHivePartitionOptions_MultiLevelAndNullability(t *testing.T) {
	// Multi-level partition columns; mixing with/without Default to exercise
	// NullAbility default.
	stmt := &tree.CreateTable{Param: &tree.ExternParam{}}
	stmt.Param.Option = []string{
		"filepath", "/data/",
		"format", "parquet",
		"hive_partitioning", "true",
		"hive_partition_columns", "year,month",
	}
	ct := makeHivePlan(
		// year: NOT NULL (Default.NullAbility=false)
		&plan.ColDef{
			Name:    "year",
			Typ:     plan.Type{Id: int32(types.T_int32)},
			Default: &plan.Default{NullAbility: false},
		},
		// month: no Default → treated as nullable (default true)
		&plan.ColDef{Name: "month", Typ: plan.Type{Id: int32(types.T_varchar), Width: 2}},
	)
	require.NoError(t, validateAndSetHivePartitionOptions(context.Background(), nil, stmt, ct))
	require.Len(t, stmt.Param.HivePartitionColTypes, 2)
	assert.False(t, stmt.Param.HivePartitionColTypes[0].NullAbility, "year declared NOT NULL")
	assert.True(t, stmt.Param.HivePartitionColTypes[1].NullAbility, "month default nullable when Default is nil")
	assert.Equal(t, int32(2), stmt.Param.HivePartitionColTypes[1].Width)
}

func TestValidateAndSetHivePartitionOptions_InvalidHiveValue(t *testing.T) {
	// parseHiveOptionsFromRawOptions returns an error path.
	stmt := &tree.CreateTable{Param: &tree.ExternParam{}}
	stmt.Param.Option = []string{
		"format", "parquet",
		"hive_partitioning", "maybe",
		"hive_partition_columns", "year",
	}
	ct := makeHivePlan(&plan.ColDef{Name: "year", Typ: plan.Type{Id: int32(types.T_int32)}})
	err := validateAndSetHivePartitionOptions(context.Background(), nil, stmt, ct)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "must be 'true' or 'false'")
}

// -------------------------------------------------------------------------
// InitStageS3Param — happy path + credential-missing error paths.
// -------------------------------------------------------------------------

func TestInitStageS3Param_HappyAndErrors(t *testing.T) {
	parse := func(raw string) *url.URL {
		u, err := url.Parse(raw)
		require.NoError(t, err)
		return u
	}

	baseCreds := map[string]string{
		stage.PARAMKEY_AWS_KEY_ID:     "AK",
		stage.PARAMKEY_AWS_SECRET_KEY: "SK",
		stage.PARAMKEY_AWS_REGION:     "us-west-2",
		stage.PARAMKEY_ENDPOINT:       "https://s3.example.com",
	}

	t.Run("happy_path", func(t *testing.T) {
		param := &tree.ExternParam{}
		param.Ctx = context.Background()
		sd := stage.StageDef{
			Url:         parse("s3://my-bucket/prefix/"),
			Credentials: baseCreds,
		}
		require.NoError(t, InitStageS3Param(param, sd))
		assert.Equal(t, tree.S3, param.ScanType)
		assert.Equal(t, "my-bucket", param.S3Param.Bucket)
		assert.Equal(t, "AK", param.S3Param.APIKey)
		assert.Equal(t, "SK", param.S3Param.APISecret)
		assert.Equal(t, "us-west-2", param.S3Param.Region)
	})

	t.Run("bad_protocol", func(t *testing.T) {
		param := &tree.ExternParam{}
		param.Ctx = context.Background()
		sd := stage.StageDef{Url: parse("http://x/")}
		require.Error(t, InitStageS3Param(param, sd))
	})

	t.Run("raw_query_rejected", func(t *testing.T) {
		param := &tree.ExternParam{}
		param.Ctx = context.Background()
		sd := stage.StageDef{Url: parse("s3://b/p/?q=1")}
		require.Error(t, InitStageS3Param(param, sd))
	})

	// Each missing-cred path.
	for _, k := range []string{
		stage.PARAMKEY_AWS_KEY_ID, stage.PARAMKEY_AWS_SECRET_KEY,
		stage.PARAMKEY_AWS_REGION, stage.PARAMKEY_ENDPOINT,
	} {
		t.Run("missing_"+k, func(t *testing.T) {
			creds := map[string]string{}
			for kk, vv := range baseCreds {
				if kk != k {
					creds[kk] = vv
				}
			}
			param := &tree.ExternParam{}
			param.Ctx = context.Background()
			sd := stage.StageDef{
				Url:         parse("s3://b/p/"),
				Credentials: creds,
			}
			err := InitStageS3Param(param, sd)
			require.Error(t, err)
			assert.Contains(t, err.Error(), k)
		})
	}

	t.Run("option_format_csv_invalid", func(t *testing.T) {
		param := &tree.ExternParam{}
		param.Ctx = context.Background()
		param.Option = []string{"format", "orc"}
		sd := stage.StageDef{
			Url:         parse("s3://b/p/"),
			Credentials: baseCreds,
		}
		require.Error(t, InitStageS3Param(param, sd))
	})

	t.Run("option_unknown_key", func(t *testing.T) {
		param := &tree.ExternParam{}
		param.Ctx = context.Background()
		param.Option = []string{"unknown", "x"}
		sd := stage.StageDef{
			Url:         parse("s3://b/p/"),
			Credentials: baseCreds,
		}
		require.Error(t, InitStageS3Param(param, sd))
	})

	t.Run("stage_filepath_option_ignored", func(t *testing.T) {
		param := &tree.ExternParam{}
		param.Ctx = context.Background()
		param.Option = []string{"filepath", "stage://pq_stage/data.parquet", "format", "parquet"}
		sd := stage.StageDef{
			Url:         parse("s3://b/prefix/data.parquet"),
			Credentials: baseCreds,
		}
		require.NoError(t, InitStageS3Param(param, sd))
		assert.Equal(t, tree.S3, param.ScanType)
		assert.Equal(t, "parquet", param.Format)
		assert.Equal(t, "b", param.S3Param.Bucket)
		assert.Equal(t, "/prefix/data.parquet", param.Filepath)
	})

	t.Run("jsonline_without_jsondata", func(t *testing.T) {
		param := &tree.ExternParam{}
		param.Ctx = context.Background()
		param.Option = []string{"format", "jsonline"}
		sd := stage.StageDef{
			Url:         parse("s3://b/p/"),
			Credentials: baseCreds,
		}
		require.Error(t, InitStageS3Param(param, sd))
	})

	t.Run("hive_legacy_option_under_stage", func(t *testing.T) {
		// The defense-in-depth hive branch under InitStageS3Param.
		param := &tree.ExternParam{}
		param.Ctx = context.Background()
		param.Option = []string{"hive_partitioning", "true", "hive_partition_columns", "year"}
		sd := stage.StageDef{
			Url:         parse("s3://b/p/"),
			Credentials: baseCreds,
		}
		require.NoError(t, InitStageS3Param(param, sd))
		assert.True(t, param.HivePartitioning)
	})

	t.Run("hive_legacy_columns_disabled_under_stage", func(t *testing.T) {
		param := &tree.ExternParam{}
		param.Ctx = context.Background()
		param.Option = []string{"hive_partitioning", "false", "hive_partition_columns", "year"}
		sd := stage.StageDef{
			Url:         parse("s3://b/p/"),
			Credentials: baseCreds,
		}
		err := InitStageS3Param(param, sd)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "requires hive_partitioning='true'")
	})
}

// -------------------------------------------------------------------------
// InitInfileOrStageParam — non-stage pass-through.
// -------------------------------------------------------------------------

func TestInitInfileOrStageParam_NonStageFallsThrough(t *testing.T) {
	param := &tree.ExternParam{}
	param.Ctx = context.Background()
	param.Option = []string{"filepath", "/data/x", "format", "parquet"}
	// proc is unused for the non-stage branch.
	require.NoError(t, InitInfileOrStageParam(param, nil))
	assert.Equal(t, "/data/x", param.Filepath)
	assert.Equal(t, "parquet", param.Format)
}

func TestInitInfileOrStageParamRetainsStageDependency(t *testing.T) {
	for _, backingURL := range []string{"file:///bound/", "s3://bucket/bound/"} {
		t.Run(backingURL, func(t *testing.T) {
			ctx := context.Background()
			proc := process.NewTopProcess(ctx, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
			backing, err := url.Parse(backingURL)
			require.NoError(t, err)
			definition := stage.StageDef{Name: "binding_stage", Url: backing, Credentials: map[string]string{
				stage.PARAMKEY_AWS_KEY_ID: "key", stage.PARAMKEY_AWS_SECRET_KEY: "secret",
				stage.PARAMKEY_AWS_REGION: "region", stage.PARAMKEY_ENDPOINT: "endpoint",
			}}
			proc.GetStageCache().Set(definition.Name, definition)
			param := &tree.ExternParam{ExParamConst: tree.ExParamConst{
				Filepath: "stage://binding_stage/input.csv", Format: tree.CSV,
			}, ExParam: tree.ExParam{Ctx: ctx}}
			require.NoError(t, InitInfileOrStageParam(param, proc))
			require.Equal(t, "stage://binding_stage/input.csv", param.StageFilepath)
			require.Equal(t, backing.Scheme == stage.S3_PROTOCOL, IsSharedETLSource(param, param.Filepath))
			require.NotEqual(t, param.StageFilepath, param.Filepath)

			param.Ctx = nil // Binding drops the execution context before serialization.
			payload, err := json.Marshal(param)
			require.NoError(t, err)
			var retained tree.ExternParam
			require.NoError(t, json.Unmarshal(payload, &retained))
			require.Equal(t, param.StageFilepath, retained.StageFilepath)
			retained.Ctx = ctx
			definition.Status = "disabled"
			proc.GetStageCache().Set(definition.Name, definition)
			require.ErrorContains(t, InitInfileOrStageParam(&retained, proc), "stage binding_stage is disabled")

			// A later bind can resolve the retained identity back to a local
			// source, even when the previous bind changed ScanType to S3.
			definition.Status = "in_use"
			definition.Url, err = url.Parse("file:///rebound/")
			require.NoError(t, err)
			proc.GetStageCache().Set(definition.Name, definition)
			require.NoError(t, InitInfileOrStageParam(&retained, proc))
			require.Equal(t, "/rebound/input.csv", retained.Filepath)
			require.Equal(t, tree.INFILE, retained.ScanType)
			require.Nil(t, retained.S3Param)
		})
	}
}

// Avoid unused import warning when some branches of types are not directly referenced.
var _ = types.T_int32

func TestGetRowSizeFromTableDefLongTextDoesNotOverflow(t *testing.T) {
	tableDef := &plan.TableDef{Cols: []*plan.ColDef{
		{Typ: plan.Type{Id: int32(types.T_text), Width: types.MaxLongTextLen}},
		{Typ: plan.Type{Id: int32(types.T_int32)}},
	}}

	got := GetRowSizeFromTableDef(tableDef, true)
	require.Equal(t, float64(math.MaxInt32), got)
	require.GreaterOrEqual(t, got, float64(0))
}

func TestNodeHasMoCtrl(t *testing.T) {
	moCtl := &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Func: &plan.ObjectRef{ObjName: "mo_ctl"}}}}
	other := &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Func: &plan.ObjectRef{ObjName: "="}}}}

	require.False(t, NodeHasMoCtrl(nil))
	require.False(t, NodeHasMoCtrl(&plan.Node{ProjectList: []*plan.Expr{other}}))

	// mo_ctl in every executable position must be detected, not just ProjectList.
	require.True(t, NodeHasMoCtrl(&plan.Node{ProjectList: []*plan.Expr{moCtl}}))
	require.True(t, NodeHasMoCtrl(&plan.Node{FilterList: []*plan.Expr{moCtl}}))
	require.True(t, NodeHasMoCtrl(&plan.Node{OnList: []*plan.Expr{moCtl}}))
	require.True(t, NodeHasMoCtrl(&plan.Node{GroupBy: []*plan.Expr{moCtl}}))
	require.True(t, NodeHasMoCtrl(&plan.Node{AggList: []*plan.Expr{moCtl}}))
	require.True(t, NodeHasMoCtrl(&plan.Node{TblFuncExprList: []*plan.Expr{moCtl}}))
	require.True(t, NodeHasMoCtrl(&plan.Node{Limit: moCtl}))
	require.True(t, NodeHasMoCtrl(&plan.Node{OrderBy: []*plan.OrderBySpec{{Expr: moCtl}}}))
	require.True(t, NodeHasMoCtrl(&plan.Node{RowsetData: &plan.RowsetData{
		Cols: []*plan.ColData{{Data: []*plan.RowsetExpr{{Expr: moCtl}}}},
	}}))
	// nested inside a function argument (e.g. mo_ctl(...) IS NOT NULL)
	require.True(t, NodeHasMoCtrl(&plan.Node{FilterList: []*plan.Expr{
		{Expr: &plan.Expr_F{F: &plan.Function{Func: &plan.ObjectRef{ObjName: "is_not_null"}, Args: []*plan.Expr{moCtl}}}},
	}}))

	// A window entry hides the call inside an Expr_W (WinSpecList), where the pre-Expr_W traversal
	// never looked: MAX(mo_ctl(...)) OVER () or mo_ctl(...) OVER (...) must still be detected.
	winWith := func(spec *plan.WindowSpec) *plan.Expr {
		return &plan.Expr{Expr: &plan.Expr_W{W: spec}}
	}
	require.True(t, NodeHasMoCtrl(&plan.Node{WinSpecList: []*plan.Expr{
		winWith(&plan.WindowSpec{WindowFunc: &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Func: &plan.ObjectRef{ObjName: "max"}, Args: []*plan.Expr{moCtl}}}}}),
	}}))
	require.True(t, NodeHasMoCtrl(&plan.Node{WinSpecList: []*plan.Expr{
		winWith(&plan.WindowSpec{PartitionBy: []*plan.Expr{moCtl}}),
	}}))
	require.True(t, NodeHasMoCtrl(&plan.Node{WinSpecList: []*plan.Expr{
		winWith(&plan.WindowSpec{OrderBy: []*plan.OrderBySpec{{Expr: moCtl}}}),
	}}))
	// a window with no mo_ctl, and a nil spec, must be safe and false.
	require.False(t, NodeHasMoCtrl(&plan.Node{WinSpecList: []*plan.Expr{
		winWith(&plan.WindowSpec{WindowFunc: &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Func: &plan.ObjectRef{ObjName: "row_number"}}}}}),
	}}))
	require.False(t, HasMoCtrl(&plan.Expr{Expr: &plan.Expr_W{W: nil}}))
}

func TestExprIsZonemappableComparisonDomain(t *testing.T) {
	for _, oid := range []types.T{types.T_char, types.T_varchar} {
		left := &plan.Expr{Typ: plan.Type{Id: int32(oid)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 0}}}
		right := &plan.Expr{Typ: left.Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 1}}}
		expr, err := BindFuncExprImplByPlanExpr(context.Background(), "=", []*plan.Expr{left, right})
		require.NoError(t, err)
		require.Equal(t, oid != types.T_char, ExprIsZonemappable(context.Background(), expr))
	}
}

func TestConstantTransposeArithmeticSemantics(t *testing.T) {
	for _, tc := range []struct {
		name, op                                 string
		constantLeft, equalityReversed, overflow bool
	}{
		{name: "absorbed addition", op: "+"},
		{name: "absorbed subtraction", op: "-"},
		{name: "constant minus column", op: "-", constantLeft: true},
		{name: "reversed equality", op: "+", equalityReversed: true},
		{name: "integer overflow", op: "+", overflow: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cc := NewMockCompilerContext(false, newPlanTestProcess(t))
			proc := cc.GetProcess()
			typ := types.T_float64.ToType()
			literal := MakePlan2Float64ConstExprWithType(1)
			target := MakePlan2Float64ConstExprWithType(1)
			if tc.op == "-" && !tc.constantLeft {
				target = MakePlan2Float64ConstExprWithType(-1)
			}
			if tc.overflow {
				typ = types.T_int64.ToType()
				literal = MakePlan2Int64ConstExprWithType(1)
				target = MakePlan2Int64ConstExprWithType(math.MaxInt64)
			}
			col := &plan.Expr{Typ: makePlan2Type(&typ), Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 0}}}
			operands := []*plan.Expr{col, literal}
			if tc.constantLeft {
				operands[0], operands[1] = operands[1], operands[0]
			}
			arithmetic, err := BindFuncExprImplByPlanExpr(proc.Ctx, tc.op, operands)
			require.NoError(t, err)
			operands = []*plan.Expr{arithmetic, target}
			if tc.equalityReversed {
				operands[0], operands[1] = operands[1], operands[0]
			}
			source, err := BindFuncExprImplByPlanExpr(proc.Ctx, "=", operands)
			require.NoError(t, err)
			normalized, err := ConstantTranspose(DeepCopyExpr(source), proc)
			require.NoError(t, err)
			input := batch.NewWithSize(1)
			input.Vecs[0] = vector.NewVec(typ, proc.Mp())
			defer input.Clean(proc.Mp())
			if tc.overflow {
				require.NoError(t, vector.AppendFixed(input.Vecs[0], int64(math.MaxInt64), false, proc.Mp()))
				input.SetRowCount(1)
			} else {
				require.NoError(t, vector.AppendFixedList(input.Vecs[0], []float64{-1e-17, 0, 1e-17, 0}, []bool{false, false, false, true}, proc.Mp()))
				input.SetRowCount(4)
			}
			for _, expr := range []*plan.Expr{source, normalized} {
				executor, err := colexec.NewExpressionExecutor(proc, expr)
				require.NoError(t, err)
				defer executor.Free()
				result, err := executor.Eval(proc, []*batch.Batch{input}, nil)
				if tc.overflow {
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrOutOfRange), "%v", err)
					continue
				}
				require.NoError(t, err)
				for i := 0; i < 3; i++ {
					require.True(t, vector.GetFixedAtWithTypeCheck[bool](result, i), "row %d", i)
				}
				require.True(t, result.IsNull(3))
			}
		})
	}
}

func TestValidateAndSetHivePartitionOptions_LowPrecisionFloat(t *testing.T) {
	stmt := &tree.CreateTable{Param: &tree.ExternParam{}}
	stmt.Param.Option = []string{
		"format", "parquet",
		"hive_partitioning", "true",
		"hive_partition_columns", "p",
	}
	for _, id := range []types.T{types.T_bf16, types.T_float16, types.T_float8, types.T_float4} {
		ct := makeHivePlan(&plan.ColDef{Name: "p", Typ: plan.Type{Id: int32(id)}})
		err := validateAndSetHivePartitionOptions(context.Background(), hiveInferenceProcess(t), stmt, ct)
		require.ErrorContains(t, err, "partition column 'p' cannot be a "+id.String()+" type")
	}
}

func TestAuthorizeExternalFileAccess(t *testing.T) {
	proc := &process.Process{Base: &process.BaseProcess{SessionInfo: process.SessionInfo{Account: "tenant", Role: "accountadmin"}}}
	for _, tc := range []struct {
		name   string
		param  tree.ExternParam
		denied bool
	}{
		{name: "server infile", param: tree.ExternParam{ExParamConst: tree.ExParamConst{Filepath: "/owned/input.csv"}}, denied: true},
		{name: "client local", param: tree.ExternParam{ExParamConst: tree.ExParamConst{Filepath: "client.csv"}, ExParam: tree.ExParam{Local: true}}},
		{name: "inline", param: tree.ExternParam{ExParamConst: tree.ExParamConst{ScanType: tree.INLINE}}},
		{name: "owned result scan", param: tree.ExternParam{ExParamConst: tree.ExParamConst{Filepath: "SHARED:/query_result/owned"}, ExParam: tree.ExParam{ExternType: int32(plan.ExternType_RESULT_SCAN)}}},
		{name: "named service", param: tree.ExternParam{ExParamConst: tree.ExParamConst{Filepath: "SHARED:owned.csv"}}, denied: true},
		{name: "remote s3", param: tree.ExternParam{ExParamConst: tree.ExParamConst{ScanType: tree.S3, Filepath: "owned.csv"}, ExParam: tree.ExParam{S3Param: &tree.S3Parameter{Endpoint: "https://owned.example", Bucket: "owned", APIKey: "owned-key", APISecret: "owned-secret"}}}},
		{name: "s3 disk", param: tree.ExternParam{ExParamConst: tree.ExParamConst{ScanType: tree.S3, Filepath: "owned.csv"}, ExParam: tree.ExParam{S3Param: &tree.S3Parameter{Endpoint: "disk", Bucket: "/owned"}}}, denied: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := AuthorizeExternalFileAccess(&tc.param, proc)
			if tc.denied {
				require.ErrorContains(t, err, "only the sys account moadmin role")
			} else {
				require.NoError(t, err)
			}
			proc.Base.SessionInfo = process.SessionInfo{Account: "sys", Role: "moadmin"}
			require.NoError(t, AuthorizeExternalFileAccess(&tc.param, proc))
			proc.Base.SessionInfo = process.SessionInfo{Account: "tenant", Role: "accountadmin"}
		})
	}
}

func hiveInferenceProcess(t *testing.T) *process.Process {
	p := testutil.NewProcess(t)
	p.Base.SessionInfo.Account = "sys"
	p.Base.SessionInfo.Role = "moadmin"
	return p
}

func TestHiveInferenceAuthorizationPrecedesListing(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.Base.SessionInfo.Account = "tenant"
	proc.Base.SessionInfo.Role = "accountadmin"
	parent := filepath.Join(t.TempDir(), "uncreated-parent")
	stmt := &tree.CreateTable{Param: &tree.ExternParam{Option: []string{"filepath", filepath.Join(parent, "part"), "format", "parquet", "hive_partitioning", "true"}}}
	err := validateAndSetHivePartitionOptions(t.Context(), proc, stmt, makeHivePlan())
	require.ErrorContains(t, err, "only the sys account moadmin role")
	_, err = os.Stat(parent)
	require.ErrorIs(t, err, os.ErrNotExist)
}

// StatFile of an S3 source closes the file service made for it, which leaves no
// connection open; OwnsETLWithType tells such a source from a named service.
func TestStatFileClosesOwnedFileService(t *testing.T) {
	var open, requests atomic.Int64
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.Header().Set("Content-Length", "3")
		w.Header().Set("Last-Modified", "Wed, 02 Sep 2026 03:04:05 GMT")
		w.WriteHeader(http.StatusOK)
	}))
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		switch state {
		case http.StateNew:
			open.Add(1)
		case http.StateClosed, http.StateHijacked:
			open.Add(-1)
		}
	}
	server.Start()
	defer server.Close()

	param := &tree.ExternParam{}
	param.Ctx = fileservice.WithSQLFileAccess(context.Background(), "sys", "moadmin")
	param.ScanType = tree.S3
	param.Filepath = "/a.csv"
	param.S3Param = &tree.S3Parameter{
		Endpoint: server.URL, Region: "us-east-1", APIKey: "id", APISecret: "secret", Bucket: "bucket",
	}
	require.True(t, OwnsETLWithType(param, param.Filepath))
	require.NoError(t, StatFile(param))
	require.Equal(t, int64(3), param.FileSize)
	require.Positive(t, requests.Load())
	require.Eventually(t, func() bool { return open.Load() == 0 }, time.Second, time.Millisecond,
		"the file service of StatFile leaves its connection open")

	named := &tree.ExternParam{}
	named.ScanType = tree.INFILE
	require.False(t, OwnsETLWithType(named, "etl:/a.csv"))
	require.True(t, OwnsETLWithType(named, "/a.csv"))
}

// TestNewHiveInferListDir lists hive directories through the S3 and local branches: the S3
// branch lists through the file service it holds until its close func closes it, a param
// without S3 settings fails, and the local branch stops when its caller stops.
func TestNewHiveInferListDir(t *testing.T) {
	ctx := fileservice.WithSQLFileAccess(context.Background(), "sys", "moadmin")
	bucket := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(bucket, "table", "year=2024"), 0o755))
	require.NoError(t, os.MkdirAll(filepath.Join(bucket, "table", "year=2025"), 0o755))

	param := &tree.ExternParam{}
	param.Ctx = ctx
	param.ScanType = tree.S3
	param.S3Param = &tree.S3Parameter{Endpoint: "disk", Bucket: bucket, APIKey: "id", APISecret: "secret"}
	list, closeList, err := newHiveInferListDir(param, "table")
	require.NoError(t, err)
	var names []string
	for entry, err := range list(ctx, "table") {
		require.NoError(t, err)
		names = append(names, entry.Name)
	}
	require.ElementsMatch(t, []string{"year=2024", "year=2025"}, names)
	closeList()
	var listErr error
	for _, err := range list(ctx, "table") {
		if err != nil {
			listErr = err
			break
		}
	}
	require.Error(t, listErr)

	missing := &tree.ExternParam{}
	missing.Ctx = ctx
	missing.ScanType = tree.S3
	_, _, err = newHiveInferListDir(missing, "table")
	require.Error(t, err)

	local := &tree.ExternParam{}
	local.Ctx = ctx
	dir := filepath.Join(bucket, "table")
	list, closeList, err = newHiveInferListDir(local, dir)
	require.NoError(t, err)
	defer closeList()
	seen := 0
	for _, err := range list(ctx, dir) {
		require.NoError(t, err)
		seen++
		break
	}
	require.Equal(t, 1, seen)
	bad := &tree.ExternParam{}
	bad.Ctx = context.Background()
	list, _, err = newHiveInferListDir(bad, dir)
	require.NoError(t, err)
	var badErr error
	for _, err := range list(context.Background(), dir) {
		badErr = err
	}
	require.Error(t, badErr)
}

func TestNormalizePrepareParamRefsNormalizesStringDomainSource(t *testing.T) {
	newParam := func(pos int32) *plan.Expr {
		return &plan.Expr{Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: pos}}}
	}
	// The witness holds its own copy of parameter 3 (as DeepCopyExpr does) and
	// also aliases the executable parameter 1 pointer.
	aliased := newParam(1)
	witnessCopy := newParam(3)
	witness := &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Args: []*plan.Expr{aliased, witnessCopy}}}}
	executable := newParam(3)
	executable.PreparedNumeric = &plan.PreparedNumericMetadata{StringDomainSource: witness}
	queryPlan := &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{
		Steps: []int32{0},
		Nodes: []*plan.Node{{ProjectList: []*plan.Expr{aliased, executable}}},
	}}}

	require.NoError(t, NormalizePrepareParamRefs(context.Background(), queryPlan))
	require.Equal(t, int32(0), aliased.GetP().Pos, "aliased reference is decremented once")
	require.Equal(t, int32(2), executable.GetP().Pos)
	require.Equal(t, int32(2), witnessCopy.GetP().Pos, "witness copy must use the same zero-based ordinal as the executable tree")
}

// Filters derived from a DNF with equal costs keep the order they are derived
// in, so planning the same query again must derive them in the same order.
func TestDNFDerivedFilterOrderIsStable(t *testing.T) {
	const query = `select sum(l_extendedprice) from lineitem, part
where (p_partkey = l_partkey and p_brand = 'Brand#12' and p_container = 'SM CASE' and p_size = 1
       and l_quantity = 1 and l_shipmode = 'AIR' and l_shipinstruct = 'NONE')
   or (p_partkey = l_partkey and p_brand = 'Brand#23' and p_container = 'MED BAG' and p_size = 2
       and l_quantity = 2 and l_shipmode = 'RAIL' and l_shipinstruct = 'COLLECT COD')`
	scanFilters := func() map[string][]string {
		stmt, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, query)
		require.NoError(t, err)
		filters := make(map[string][]string)
		for _, node := range stmt.GetQuery().Nodes {
			if node.NodeType == plan.Node_TABLE_SCAN {
				for _, filter := range node.FilterList {
					filters[node.TableDef.Name] = append(filters[node.TableDef.Name], filter.String())
				}
			}
		}
		return filters
	}
	want := scanFilters()
	require.Len(t, want["part"], 3)
	require.Len(t, want["lineitem"], 3)
	for range 20 {
		require.Equal(t, want, scanFilters())
	}
}

func TestPrepareDoExpressionParameters(t *testing.T) {
	stmt, err := mysql.ParseOne(t.Context(), "prepare p from 'do @answer := cast(? as signed), abs(?)'", 1)
	require.NoError(t, err)
	t.Cleanup(stmt.Free)

	p, err := BuildPlan(NewEmptyCompilerContext(newPlanTestProcess(t)), stmt, false, nil)
	require.NoError(t, err)
	prepared := p.GetDcl().GetPrepare()
	require.NotNil(t, prepared)
	require.Len(t, prepared.GetParamTypes(), 2)
	require.Empty(t, GetResultColumnsFromPlan(prepared.GetPlan()))
}
