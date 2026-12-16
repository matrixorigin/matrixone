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

package explain

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

// explainLiteralUnrenderableType is a zero-width type that the vector codec carries
// but neither Vector.String nor literalVecElementText knows how to render.
var explainLiteralUnrenderableType = types.T_any.ToType()

var explainLiteralCompleteOptions = &ExplainOptions{Format: EXPLAIN_FORMAT_TEXT, CompleteLiteralVectors: true}

func explainLiteralDescribe(t *testing.T, expr *plan.Expr, options *ExplainOptions) (string, error) {
	t.Helper()
	var buf bytes.Buffer
	err := describeExpr(context.Background(), expr, options, &buf)
	return buf.String(), err
}

func explainLiteralSval(value string, isBin bool) *plan.Expr {
	return &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_varchar)},
		Expr: &plan.Expr_Lit{Lit: &plan.Literal{
			Value: &plan.Literal_Sval{Sval: value},
			IsBin: isBin,
		}},
	}
}

func explainLiteralColumn(name string) *plan.Expr {
	return &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_varchar)},
		Expr: &plan.Expr_Col{Col: &plan.ColRef{Name: name}},
	}
}

func explainLiteralCall(fid int32, name string, args ...*plan.Expr) *plan.Expr {
	return &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_bool)},
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{Obj: function.EncodeOverloadID(fid, 0), ObjName: name},
			Args: args,
		}},
	}
}

func explainLiteralVecExpr(t *testing.T, build func(vec *vector.Vector, mp *mpool.MPool)) *plan.Expr {
	t.Helper()
	mp := mpool.MustNew(t.Name())
	vec := vector.NewVec(types.T_int32.ToType())
	build(vec, mp)
	data, err := vec.MarshalBinary()
	require.NoError(t, err)
	length := vec.Length()
	vec.Free(mp)
	require.Zero(t, mp.CurrNB())
	return &plan.Expr{Expr: &plan.Expr_Vec{Vec: &plan.LiteralVec{Len: int32(length), Data: data}}}
}

func explainLiteralInt32Vec(t *testing.T, values ...int32) *plan.Expr {
	t.Helper()
	return explainLiteralVecExpr(t, func(vec *vector.Vector, mp *mpool.MPool) {
		for _, value := range values {
			require.NoError(t, vector.AppendFixed(vec, value, false, mp))
		}
	})
}

func TestDescribeExprScalarLiteralRendering(t *testing.T) {
	ts, err := types.ParseTimestamp(time.UTC, "2024-01-02 03:04:05.123456", 6)
	require.NoError(t, err)
	timestamp := func(scale int32) *plan.Expr {
		return &plan.Expr{
			Typ:  plan.Type{Id: int32(types.T_timestamp), Scale: scale},
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Timestampval{Timestampval: int64(ts)}}},
		}
	}
	vecVal := func(value string) *plan.Expr {
		return &plan.Expr{
			Typ:  plan.Type{Id: int32(types.T_array_float32)},
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_VecVal{VecVal: value}}},
		}
	}

	for _, tc := range []struct {
		name    string
		expr    *plan.Expr
		options *ExplainOptions
		want    string
	}{
		{"timestamp keeps microsecond scale in UTC", timestamp(6), NewExplainDefaultOptions(), "2024-01-02 03:04:05.123456"},
		{"timestamp honors a smaller declared scale", timestamp(0), NewExplainDefaultOptions(), "2024-01-02 03:04:05"},
		{"binary string is hex in complete mode", explainLiteralSval("AB", true), explainLiteralCompleteOptions, "0x4142"},
		{"non-printable string is hex in complete mode", explainLiteralSval(string([]byte{0xff, 0x00}), false), explainLiteralCompleteOptions, "0xFF00"},
		{"printable string stays quoted in complete mode", explainLiteralSval("Résumé", false), explainLiteralCompleteOptions, "'Résumé'"},
		{"binary string stays quoted text by default", explainLiteralSval("AB", true), NewExplainDefaultOptions(), "'AB'"},
		{"non-printable string is escaped by default", explainLiteralSval(string([]byte{0xff, 0x00}), false), NewExplainDefaultOptions(), `'\xff\x00'`},
		{"non-printable string is escaped with nil options", explainLiteralSval(string([]byte{0x01}), false), nil, `'\x01'`},
		{"printable vector literal is verbatim", vecVal("[1,2,3]"), NewExplainDefaultOptions(), "[1,2,3]"},
		{"binary vector literal is hex", vecVal(string([]byte{0x00, 0x00, 0x80, 0x3f})), NewExplainDefaultOptions(), "0x0000803F"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := explainLiteralDescribe(t, tc.expr, tc.options)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestDescribeExprRejectsUnserializableLiterals(t *testing.T) {
	for _, tc := range []struct {
		name    string
		expr    *plan.Expr
		options *ExplainOptions
		message string
	}{
		{
			name:    "empty vector literal",
			expr:    &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_VecVal{}}}},
			options: NewExplainDefaultOptions(),
			message: "vector literal cannot be serialized",
		},
		{
			name:    "literal without a value",
			expr:    &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{}}},
			options: NewExplainDefaultOptions(),
			message: "unsupported literal value <nil>",
		},
		{
			name:    "json literal kind is not rendered",
			expr:    &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Jsonval{Jsonval: "{}"}}}},
			options: NewExplainDefaultOptions(),
			message: "unsupported literal value *plan.Literal_Jsonval",
		},
		{
			name:    "missing literal vector in complete mode",
			expr:    &plan.Expr{Expr: &plan.Expr_Vec{}},
			options: explainLiteralCompleteOptions,
			message: "literal vector cannot be serialized",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := explainLiteralDescribe(t, tc.expr, tc.options)
			require.Error(t, err)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "%v", err)
			require.Contains(t, err.Error(), tc.message)
		})
	}

	t.Run("literal error propagates through a function argument", func(t *testing.T) {
		expr := explainLiteralCall(function.EQUAL, "=",
			explainLiteralColumn("c"),
			&plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{}}})
		_, err := explainLiteralDescribe(t, expr, NewExplainDefaultOptions())
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "%v", err)
		require.Contains(t, err.Error(), "unsupported literal value")
	})
}

func TestExplainTextPrintabilityHelpers(t *testing.T) {
	require.True(t, isPrintableUTF8(""))
	require.True(t, isPrintableUTF8("東京 a"))
	require.False(t, isPrintableUTF8("a\nb"), "control characters are not printable")
	require.False(t, isPrintableUTF8(string([]byte{0xff})), "invalid UTF-8 is not printable")

	require.Equal(t, "plain", printableVectorText("plain"))
	require.Equal(t, "0x610A", printableVectorText("a\n"))
	require.Equal(t, "0xFF", printableVectorText(string([]byte{0xff})))
}

func TestLiteralVecTextModes(t *testing.T) {
	ctx := context.Background()
	values := make([]int32, 17)
	for i := range values {
		values[i] = int32(i + 1)
	}
	seventeen := explainLiteralInt32Vec(t, values...).GetVec()
	two := explainLiteralInt32Vec(t, 7, 8).GetVec()
	one := explainLiteralInt32Vec(t, 42).GetVec()
	withNull := explainLiteralVecExpr(t, func(vec *vector.Vector, mp *mpool.MPool) {
		require.NoError(t, vector.AppendFixed(vec, int32(1), false, mp))
		require.NoError(t, vector.AppendFixed(vec, int32(0), true, mp))
	}).GetVec()

	t.Run("text mode truncates beyond sixteen values", func(t *testing.T) {
		got, err := literalVecText(ctx, seventeen, false)
		require.NoError(t, err)
		require.True(t, strings.HasSuffix(got, "... 17 values"), got)
		require.Contains(t, got, "16")
		require.NotContains(t, strings.TrimSuffix(got, "... 17 values"), "17")
	})
	t.Run("text mode keeps sixteen or fewer values verbatim", func(t *testing.T) {
		got, err := literalVecText(ctx, two, false)
		require.NoError(t, err)
		require.Equal(t, "[7 8]", got)
	})
	t.Run("complete mode keeps every value", func(t *testing.T) {
		got, err := literalVecText(ctx, seventeen, true)
		require.NoError(t, err)
		require.Equal(t, "[1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17]", got)
	})
	t.Run("complete mode renders a single value without brackets", func(t *testing.T) {
		got, err := literalVecText(ctx, one, true)
		require.NoError(t, err)
		require.Equal(t, "42", got)
	})
	t.Run("complete mode renders NULL elements", func(t *testing.T) {
		got, err := literalVecText(ctx, withNull, true)
		require.NoError(t, err)
		require.Equal(t, "[1, NULL]", got)
	})
	t.Run("rendering does not mutate the encoded input", func(t *testing.T) {
		before := bytes.Clone(seventeen.Data)
		_, err := literalVecText(ctx, seventeen, false)
		require.NoError(t, err)
		require.Equal(t, before, seventeen.Data)
	})

	// T_any decodes as a vector but has no text renderer, so the
	// element/String renderers panic; the panic must become the invalid
	// vector outcome instead of escaping.
	unrenderable := func() *plan.LiteralVec {
		vec := vector.NewVec(explainLiteralUnrenderableType)
		vec.SetLength(1)
		data, err := vec.MarshalBinary()
		require.NoError(t, err)
		vec.Free(nil)
		decoded := vector.NewVec(types.T_any.ToType())
		defer decoded.Free(nil)
		require.NoError(t, decoded.UnmarshalBinary(data), "the fixture must pass decoding and fail only in rendering")
		require.Equal(t, 1, decoded.Length())
		return &plan.LiteralVec{Len: 1, Data: data}
	}()
	for _, tc := range []struct {
		name string
		vec  *plan.LiteralVec
	}{
		{"nil vector", nil},
		{"malformed encoding", &plan.LiteralVec{Len: 1, Data: []byte{0xff}}},
		{"renderer panic", unrenderable},
	} {
		t.Run(tc.name+" is a diagnostic in text mode", func(t *testing.T) {
			got, err := literalVecText(ctx, tc.vec, false)
			require.NoError(t, err)
			require.Equal(t, "<invalid-vector>", got)
		})
		t.Run(tc.name+" is rejected in complete mode", func(t *testing.T) {
			got, err := literalVecText(ctx, tc.vec, true)
			require.Empty(t, got)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "%v", err)
			require.Contains(t, err.Error(), "literal vector cannot be serialized")
		})
	}

	t.Run("describeExpr routes vectors by option", func(t *testing.T) {
		expr := &plan.Expr{Expr: &plan.Expr_Vec{Vec: two}}
		text, err := explainLiteralDescribe(t, expr, NewExplainDefaultOptions())
		require.NoError(t, err)
		require.Equal(t, "[7 8]", text)
		complete, err := explainLiteralDescribe(t, expr, explainLiteralCompleteOptions)
		require.NoError(t, err)
		require.Equal(t, "[7, 8]", complete)
		invalid, err := explainLiteralDescribe(t, &plan.Expr{Expr: &plan.Expr_Vec{}}, nil)
		require.NoError(t, err)
		require.Equal(t, "<invalid-vector>", invalid)
	})
}

func TestLiteralVecElementTextByType(t *testing.T) {
	mp := mpool.MustNew(t.Name())
	ts, err := types.ParseTimestamp(time.UTC, "2024-01-02 03:04:05.123456", 6)
	require.NoError(t, err)
	dt, err := types.ParseDatetime("2024-01-02 03:04:05.123456", 6)
	require.NoError(t, err)
	tm, err := types.ParseTime("03:04:05.123", 3)
	require.NoError(t, err)
	d64, err := types.ParseDecimal64("1.20", 10, 2)
	require.NoError(t, err)
	d128, err := types.ParseDecimal128("12.345", 20, 3)
	require.NoError(t, err)
	d256, err := types.ParseDecimal256("-7.5", 40, 1)
	require.NoError(t, err)
	uuid, err := types.ParseUuid("6ba7b810-9dad-11d1-80b4-00c04fd430c8")
	require.NoError(t, err)
	tsValue := types.BuildTS(10, 2)
	var rowid types.Rowid
	var blockid types.Blockid

	fixed := func(oid types.T, scale int32, append func(*vector.Vector) error) *vector.Vector {
		typ := oid.ToType()
		typ.Scale = scale
		vec := vector.NewVec(typ)
		require.NoError(t, append(vec))
		return vec
	}
	str := func(oid types.T, value []byte) *vector.Vector {
		return fixed(oid, 0, func(vec *vector.Vector) error { return vector.AppendBytes(vec, value, false, mp) })
	}

	for _, tc := range []struct {
		name string
		vec  *vector.Vector
		want string
	}{
		{"bool", fixed(types.T_bool, 0, func(v *vector.Vector) error { return vector.AppendFixed(v, true, false, mp) }), "true"},
		{"bit", fixed(types.T_bit, 0, func(v *vector.Vector) error { return vector.AppendFixed(v, uint64(5), false, mp) }), "5"},
		{"int8", fixed(types.T_int8, 0, func(v *vector.Vector) error { return vector.AppendFixed(v, int8(-8), false, mp) }), "-8"},
		{"int16", fixed(types.T_int16, 0, func(v *vector.Vector) error { return vector.AppendFixed(v, int16(-16), false, mp) }), "-16"},
		{"int32", fixed(types.T_int32, 0, func(v *vector.Vector) error { return vector.AppendFixed(v, int32(-32), false, mp) }), "-32"},
		{"int64", fixed(types.T_int64, 0, func(v *vector.Vector) error { return vector.AppendFixed(v, int64(-64), false, mp) }), "-64"},
		{"uint8", fixed(types.T_uint8, 0, func(v *vector.Vector) error { return vector.AppendFixed(v, uint8(8), false, mp) }), "8"},
		{"uint16", fixed(types.T_uint16, 0, func(v *vector.Vector) error { return vector.AppendFixed(v, uint16(16), false, mp) }), "16"},
		{"uint32", fixed(types.T_uint32, 0, func(v *vector.Vector) error { return vector.AppendFixed(v, uint32(32), false, mp) }), "32"},
		{"uint64", fixed(types.T_uint64, 0, func(v *vector.Vector) error { return vector.AppendFixed(v, uint64(64), false, mp) }), "64"},
		{"float32", fixed(types.T_float32, 0, func(v *vector.Vector) error { return vector.AppendFixed(v, float32(1.5), false, mp) }), "1.5"},
		{"float64", fixed(types.T_float64, 0, func(v *vector.Vector) error { return vector.AppendFixed(v, 2.25, false, mp) }), "2.25"},
		{"date", fixed(types.T_date, 0, func(v *vector.Vector) error {
			return vector.AppendFixed(v, types.DateFromCalendar(2024, 1, 2), false, mp)
		}), "2024-01-02"},
		{"datetime", fixed(types.T_datetime, 6, func(v *vector.Vector) error { return vector.AppendFixed(v, dt, false, mp) }), "2024-01-02 03:04:05.123456"},
		{"time", fixed(types.T_time, 3, func(v *vector.Vector) error { return vector.AppendFixed(v, tm, false, mp) }), "03:04:05.123"},
		{"timestamp", fixed(types.T_timestamp, 6, func(v *vector.Vector) error { return vector.AppendFixed(v, ts, false, mp) }), "2024-01-02 03:04:05.123456"},
		{"decimal64", fixed(types.T_decimal64, 2, func(v *vector.Vector) error { return vector.AppendFixed(v, d64, false, mp) }), "1.20"},
		{"decimal128", fixed(types.T_decimal128, 3, func(v *vector.Vector) error { return vector.AppendFixed(v, d128, false, mp) }), "12.345"},
		{"decimal256", fixed(types.T_decimal256, 1, func(v *vector.Vector) error { return vector.AppendFixed(v, d256, false, mp) }), "-7.5"},
		{"enum", fixed(types.T_enum, 0, func(v *vector.Vector) error { return vector.AppendFixed(v, types.Enum(3), false, mp) }), types.Enum(3).String()},
		{"year", fixed(types.T_year, 0, func(v *vector.Vector) error { return vector.AppendFixed(v, types.MoYear(2024), false, mp) }), "2024"},
		{"uuid", fixed(types.T_uuid, 0, func(v *vector.Vector) error { return vector.AppendFixed(v, uuid, false, mp) }), "6ba7b810-9dad-11d1-80b4-00c04fd430c8"},
		{"ts", fixed(types.T_TS, 0, func(v *vector.Vector) error { return vector.AppendFixed(v, tsValue, false, mp) }), tsValue.String()},
		{"rowid", fixed(types.T_Rowid, 0, func(v *vector.Vector) error { return vector.AppendFixed(v, rowid, false, mp) }), rowid.String()},
		{"blockid", fixed(types.T_Blockid, 0, func(v *vector.Vector) error { return vector.AppendFixed(v, blockid, false, mp) }), blockid.String()},
		{"char", str(types.T_char, []byte("a b")), `"a b"`},
		{"varchar quotes embedded quotes", str(types.T_varchar, []byte(`x"y`)), `"x\"y"`},
		{"varchar non-printable is hex", str(types.T_varchar, []byte{0xff, 0x00}), "0xFF00"},
		{"json", str(types.T_json, []byte(`{"k":1}`)), `"{\"k\":1}"`},
		{"text", str(types.T_text, []byte("t")), `"t"`},
		{"blob", str(types.T_blob, []byte{0x01}), "0x01"},
		{"datalink", str(types.T_datalink, []byte("file:///a")), `"file:///a"`},
		{"geometry", str(types.T_geometry, []byte{0x01, 0x02}), "0x0102"},
		{"geometry32", str(types.T_geometry32, []byte("g")), `"g"`},
		{"binary", str(types.T_binary, []byte("AB")), "0x4142"},
		{"varbinary", str(types.T_varbinary, []byte("Z")), "0x5A"},
		{"vecf32", fixed(types.T_array_float32, 0, func(v *vector.Vector) error {
			return vector.AppendArray(v, []float32{1, 2.5}, false, mp)
		}), "[1 2.5]"},
		{"vecf64", fixed(types.T_array_float64, 0, func(v *vector.Vector) error {
			return vector.AppendArray(v, []float64{3, 4}, false, mp)
		}), "[3 4]"},
		// BF16 and Float16 elements print their raw bit patterns: bf16(1.0) = 0x3F80, fp16(2.0) = 0x4000.
		{"vecbf16", fixed(types.T_array_bf16, 0, func(v *vector.Vector) error {
			return vector.AppendArray(v, []types.BF16{types.BF16FromFloat32(1)}, false, mp)
		}), "[16256]"},
		{"vecf16", fixed(types.T_array_float16, 0, func(v *vector.Vector) error {
			return vector.AppendArray(v, []types.Float16{types.Float16FromFloat32(2)}, false, mp)
		}), "[16384]"},
		{"vecint8", fixed(types.T_array_int8, 0, func(v *vector.Vector) error {
			return vector.AppendArray(v, []int8{-1, 2}, false, mp)
		}), "[-1 2]"},
		{"vecuint8", fixed(types.T_array_uint8, 0, func(v *vector.Vector) error {
			return vector.AppendArray(v, []uint8{1, 255}, false, mp)
		}), "[1 255]"},
		{"null element", fixed(types.T_varchar, 0, func(v *vector.Vector) error { return vector.AppendBytes(v, nil, true, mp) }), "NULL"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			defer tc.vec.Free(mp)
			require.Equal(t, tc.want, literalVecElementText(tc.vec, 0))
		})
	}
	require.Zero(t, mp.CurrNB())
}

func TestFuncExprExplainHidesSerializedKeyOperandsOnlyInTextMode(t *testing.T) {
	cpkey := catalog.PrefixPriColName + "pk"
	cbkey := "t." + catalog.PrefixCBColName + "cb"
	literal := explainLiteralSval("k", false)
	list := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_tuple)},
		Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{
			explainLiteralSval("a", false), explainLiteralSval("b", false),
		}}},
	}

	for _, tc := range []struct {
		name               string
		expr               *plan.Expr
		wantText, wantFull string
	}{
		{
			name:     "prefix_eq standard function",
			expr:     explainLiteralCall(function.PREFIX_EQ, "prefix_eq", explainLiteralColumn("c"), literal),
			wantText: "prefix_eq(c)",
			wantFull: "prefix_eq(c, 'k')",
		},
		{
			name:     "prefix_in standard function",
			expr:     explainLiteralCall(function.PREFIX_IN, "prefix_in", explainLiteralColumn("c"), literal),
			wantText: "prefix_in(c)",
			wantFull: "prefix_in(c, 'k')",
		},
		{
			name:     "prefix_between standard function",
			expr:     explainLiteralCall(function.PREFIX_BETWEEN, "prefix_between", explainLiteralColumn("c"), literal, literal),
			wantText: "prefix_between(c)",
			wantFull: "prefix_between(c, 'k', 'k')",
		},
		{
			name:     "prefix_in_range standard function",
			expr:     explainLiteralCall(function.PREFIX_IN_RANGE, "prefix_in_range", explainLiteralColumn("c"), literal),
			wantText: "prefix_in_range(c)",
			wantFull: "prefix_in_range(c, 'k')",
		},
		{
			name:     "comparison on compound primary key column",
			expr:     explainLiteralCall(function.EQUAL, "=", explainLiteralColumn(cpkey), literal),
			wantText: "(" + cpkey + " = )",
			wantFull: "(" + cpkey + " = 'k')",
		},
		{
			name:     "comparison on qualified cluster-by column",
			expr:     explainLiteralCall(function.GREAT_THAN, ">", explainLiteralColumn(cbkey), literal),
			wantText: "(" + cbkey + " > )",
			wantFull: "(" + cbkey + " > 'k')",
		},
		{
			name:     "in predicate on compound primary key column",
			expr:     explainLiteralCall(function.IN, "in", explainLiteralColumn(cpkey), list),
			wantText: cpkey + " in ()",
			wantFull: cpkey + " in ('a', 'b')",
		},
		{
			name:     "ordinary column keeps its comparison operand",
			expr:     explainLiteralCall(function.EQUAL, "=", explainLiteralColumn("x"+catalog.PrefixPriColName), literal),
			wantText: "(x" + catalog.PrefixPriColName + " = 'k')",
			wantFull: "(x" + catalog.PrefixPriColName + " = 'k')",
		},
		{
			name:     "column compared with column is not hidden",
			expr:     explainLiteralCall(function.EQUAL, "=", explainLiteralColumn(cpkey), explainLiteralColumn(cpkey)),
			wantText: "(" + cpkey + " = " + cpkey + ")",
			wantFull: "(" + cpkey + " = " + cpkey + ")",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			text, err := explainLiteralDescribe(t, tc.expr, NewExplainDefaultOptions())
			require.NoError(t, err)
			require.Equal(t, tc.wantText, text)
			nilOptions, err := explainLiteralDescribe(t, tc.expr, nil)
			require.NoError(t, err)
			require.Equal(t, tc.wantText, nilOptions, "nil options behave like text mode")
			full, err := explainLiteralDescribe(t, tc.expr, explainLiteralCompleteOptions)
			require.NoError(t, err)
			require.Equal(t, tc.wantFull, full)
		})
	}
}

func TestFuncExprExplainAggregateDistinctPrefix(t *testing.T) {
	registered, err := function.GetFunctionByName(context.Background(), "sum", []types.Type{types.T_int32.ToType()})
	require.NoError(t, err)
	call := func(obj int64) *plan.Expr {
		return &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_int64)},
			Expr: &plan.Expr_F{F: &plan.Function{
				Func: &plan.ObjectRef{Obj: obj, ObjName: "sum"},
				Args: []*plan.Expr{{Expr: &plan.Expr_Col{Col: &plan.ColRef{Name: "v"}}}},
			}},
		}
	}
	distinctObj := int64(uint64(registered.GetEncodedOverloadID()) | function.Distinct)
	plain, err := explainLiteralDescribe(t, call(registered.GetEncodedOverloadID()), NewExplainDefaultOptions())
	require.NoError(t, err)
	require.Equal(t, "sum(v)", plain)
	distinct, err := explainLiteralDescribe(t, call(distinctObj), NewExplainDefaultOptions())
	require.NoError(t, err)
	require.Equal(t, "sum(DISTINCT v)", distinct)
}
