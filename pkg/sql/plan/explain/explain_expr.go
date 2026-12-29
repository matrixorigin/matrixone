// Copyright 2021 - 2022 Matrix Origin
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
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/geo"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
)

func describeMessage(m *plan.MsgHeader, buf *bytes.Buffer) {
	buf.WriteString("[tag ")
	fmt.Fprintf(buf, "%d", m.MsgTag)
	buf.WriteString(" , type ")
	msgType := message.MsgType(m.MsgType)
	buf.WriteString(msgType.MessageName())
	buf.WriteString("]")
}

func describeColRef(col *plan.ColRef, buf *bytes.Buffer) {
	if strings.HasPrefix(col.Name, catalog.PrefixIndexTableName) {
		dotIdx := strings.Index(col.Name, ".")
		if dotIdx > 0 {
			buf.WriteString(col.Name[dotIdx+1:])
		} else {
			buf.WriteString(col.Name)
		}
	} else if len(col.Name) > 0 {
		buf.WriteString(col.Name)
	} else {
		buf.WriteString("#[")
		buf.WriteString(strconv.Itoa(int(col.RelPos)))
		buf.WriteString(",")
		buf.WriteString(strconv.Itoa(int(col.ColPos)))
		buf.WriteString("]")
	}
}

// recursiveDedupKeyColumns names the columns a recursive CTE compares, in the
// notation of its "Output" line; none when it compares the whole row.
func recursiveDedupKeyColumns(keys []int32) []string {
	columns := make([]string, len(keys))
	for i, pos := range keys {
		columns[i] = fmt.Sprintf("#[0,%d]", pos)
	}
	return columns
}

type firstVisitKey struct {
	node    *plan.Node
	columns string
	minimum *plan.Node
}

// SetFirstVisitKey matches the plan used for compilation. For prepared
// statements, filling in parameters for display can make an ineligible
// filter or depth bound look like a literal. The copy keeps node positions.
func (o *ExplainOptions) SetFirstVisitKey(execution, display *plan.Query, getVar func(string) (any, error)) {
	o.firstVisit = nil
	if len(execution.GetSteps()) < 2 || len(execution.Nodes) != len(display.GetNodes()) {
		return
	}
	for i, node := range execution.Nodes {
		if node.GetNodeType() != plan.Node_RECURSIVE_CTE {
			continue
		}
		keys, bound := plan2.FindRecursiveFirstVisit(execution, node)
		if len(keys) == 0 {
			continue
		}
		value, err := getVar("cte_max_recursion_depth")
		if limit, ok := value.(int64); err == nil && ok && limit >= bound {
			o.firstVisit = &firstVisitKey{node: display.Nodes[i], columns: strings.Join(recursiveDedupKeyColumns(keys), ", ")}
			for j, agg := range execution.Nodes {
				if agg.GetNodeType() == plan.Node_AGG && plan2.RecursiveMinimumBound(execution, agg) != 0 {
					o.firstVisit.minimum = display.Nodes[j]
					break
				}
			}
		}
		return
	}
}

func describeExpr(ctx context.Context, expr *plan.Expr, options *ExplainOptions, buf *bytes.Buffer) error {
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_Col:
		describeColRef(exprImpl.Col, buf)

	case *plan.Expr_Lit:
		if exprImpl.Lit.Isnull {
			buf.WriteString("(null)")
			break
		}

		switch val := exprImpl.Lit.Value.(type) {
		case *plan.Literal_I8Val:
			fmt.Fprintf(buf, "%d", val.I8Val)
		case *plan.Literal_I16Val:
			fmt.Fprintf(buf, "%d", val.I16Val)
		case *plan.Literal_I32Val:
			fmt.Fprintf(buf, "%d", val.I32Val)
		case *plan.Literal_I64Val:
			fmt.Fprintf(buf, "%d", val.I64Val)
		case *plan.Literal_U8Val:
			fmt.Fprintf(buf, "%d", val.U8Val)
		case *plan.Literal_U16Val:
			fmt.Fprintf(buf, "%d", val.U16Val)
		case *plan.Literal_U32Val:
			fmt.Fprintf(buf, "%d", val.U32Val)
		case *plan.Literal_U64Val:
			fmt.Fprintf(buf, "%d", val.U64Val)
		case *plan.Literal_Fval:
			fmt.Fprintf(buf, "%v", strconv.FormatFloat(float64(val.Fval), 'f', -1, 32))
		case *plan.Literal_Dval:
			fmt.Fprintf(buf, "%v", strconv.FormatFloat(val.Dval, 'f', -1, 64))
		case *plan.Literal_Dateval:
			fmt.Fprintf(buf, "%s", types.Date(val.Dateval))
		case *plan.Literal_Datetimeval:
			fmt.Fprintf(buf, "%s", types.Datetime(val.Datetimeval).String2(expr.Typ.Scale))
		case *plan.Literal_Timeval:
			fmt.Fprintf(buf, "%s", types.Time(val.Timeval).String2(expr.Typ.Scale))
		case *plan.Literal_Timestampval:
			fmt.Fprintf(buf, "%s", types.Timestamp(val.Timestampval).String2(time.UTC, expr.Typ.Scale))
		case *plan.Literal_Sval:
			if expr.Typ.Id == int32(types.T_geometry) || expr.Typ.Id == int32(types.T_geometry32) {
				// A geometry literal carries raw WKB bytes that are not
				// printable; render its WKT so EXPLAIN output is readable and
				// stable rather than emitting binary into the plan text.
				buf.WriteString("'" + geometryLiteralText(expr.Typ.Id, val.Sval) + "'")
			} else if exprImpl.Lit.IsSerialized {
				// Text diagnostics redact tuple-encoded values. SQL JSON instead
				// preserves their bytes and type without interpreting tuple contents.
				if options != nil && options.CompleteLiteralVectors {
					fmt.Fprintf(buf, "serialized(type=%d,width=%d,scale=%d,value=0x%X)", expr.Typ.Id, expr.Typ.Width, expr.Typ.Scale, []byte(val.Sval))
				} else {
					buf.WriteString("'<opaque>'")
				}
			} else if exprImpl.Lit.IsBin || !isPrintableUTF8(val.Sval) {
				// SQL hex/bit literals and arbitrary non-text bytes remain useful
				// when rendered canonically, without leaking invalid UTF-8 or
				// terminal control characters into EXPLAIN output.
				fmt.Fprintf(buf, "0x%X", []byte(val.Sval))
			} else {
				buf.WriteString("'" + val.Sval + "'")
			}
		case *plan.Literal_Bval:
			fmt.Fprintf(buf, "%v", val.Bval)
		case *plan.Literal_EnumVal:
			fmt.Fprintf(buf, "%v", val.EnumVal)
		case *plan.Literal_Decimal64Val:
			fmt.Fprintf(buf, "%s", types.Decimal64(val.Decimal64Val.A).Format(expr.Typ.GetScale()))
		case *plan.Literal_Decimal128Val:
			fmt.Fprintf(buf, "%s",
				types.Decimal128{B0_63: uint64(val.Decimal128Val.A), B64_127: uint64(val.Decimal128Val.B)}.Format(expr.Typ.GetScale()))
		case *plan.Literal_VecVal:
			if exprImpl.Lit.IsSerialized || val.VecVal == "" {
				return moerr.NewInvalidInput(ctx, "vector literal cannot be serialized for EXPLAIN FORMAT=JSON")
			}
			buf.WriteString(printableVectorText(val.VecVal))
		default:
			return moerr.NewInvalidInputf(ctx, "unsupported literal value %T", val)
		}

	case *plan.Expr_F:
		err := funcExprExplain(ctx, expr.GetF(), &expr.Typ, options, buf)
		if err != nil {
			return err
		}
	case *plan.Expr_W:
		w := exprImpl.W
		err := funcExprExplain(ctx, w.WindowFunc.GetF(), &expr.Typ, options, buf)
		if err != nil {
			return err
		}

		if len(w.PartitionBy) > 0 {
			buf.WriteString("; Partition By: ")
			for i, arg := range w.PartitionBy {
				if i > 0 {
					buf.WriteString(", ")
				}
				err = describeExpr(ctx, arg, options, buf)
				if err != nil {
					return err
				}
			}
		}

		if len(w.OrderBy) > 0 {
			buf.WriteString("; Order By: ")
			for i, arg := range w.OrderBy {
				if i > 0 {
					buf.WriteString(", ")
				}
				err = describeExpr(ctx, arg.Expr, options, buf)
				if err != nil {
					return err
				}
			}
		}
	case *plan.Expr_Sub:
		subqryExpr := expr.Expr.(*plan.Expr_Sub)
		buf.WriteString("subquery nodeId = " + strconv.FormatInt(int64(subqryExpr.Sub.NodeId), 10))
	case *plan.Expr_Dependent:
		d := exprImpl.Dependent
		buf.WriteString("dependent program=" + strconv.FormatUint(uint64(d.ProgramId), 10) + " occurrence=" + strconv.FormatUint(uint64(d.OccurrenceId), 10) + " reducer=" + d.Reducer.String())
	case *plan.Expr_Slot:
		s := exprImpl.Slot
		buf.WriteString("slot[" + strconv.FormatUint(uint64(s.ProgramId), 10) + "," + strconv.FormatUint(uint64(s.Ordinal), 10) + "]")
	case *plan.Expr_Corr:
		buf.WriteString("#[")
		buf.WriteString(strconv.FormatInt(int64(exprImpl.Corr.RelPos), 10))
		buf.WriteString(",")
		buf.WriteString(strconv.FormatInt(int64(exprImpl.Corr.ColPos), 10))
		buf.WriteString(":")
		buf.WriteString(strconv.FormatInt(int64(exprImpl.Corr.Depth), 10))
		buf.WriteString("]")
	case *plan.Expr_V:
		if exprImpl.V.System {
			if exprImpl.V.Global {
				buf.WriteString("@@global." + exprImpl.V.Name)
			} else {
				buf.WriteString("@@session." + exprImpl.V.Name)
			}
		} else if name, local := strings.CutPrefix(exprImpl.V.Name, plan2.StoredProcedureVariablePrefix); local {
			buf.WriteString(name)
		} else {
			buf.WriteString("@" + exprImpl.V.Name)
		}
	case *plan.Expr_P:
		buf.WriteString("?")
	case *plan.Expr_List:
		exprlist := expr.Expr.(*plan.Expr_List)
		if exprlist.List.List != nil {
			exprListDescImpl := NewExprListDescribeImpl(exprlist.List.List)
			err := exprListDescImpl.GetDescription(ctx, options, buf)
			if err != nil {
				return err
			}
		}
	case *plan.Expr_Vec:
		value, err := literalVecText(ctx, exprImpl.Vec, options != nil && options.CompleteLiteralVectors)
		if err != nil {
			return err
		}
		buf.WriteString(value)
	case *plan.Expr_T:
		tt := types.T(expr.Typ.Id)
		if tt.IsDecimal() {
			fmt.Fprintf(buf, "%s(%d, %d))", tt.String(), expr.Typ.Width, expr.Typ.Scale)
		} else {
			fmt.Fprintf(buf, "%s)", tt.String())
		}
	default:
		panic("unsupported expr")
	}
	return nil
}

func isPrintableUTF8(value string) bool {
	return utf8.ValidString(value) &&
		strings.IndexFunc(value, func(r rune) bool { return !unicode.IsPrint(r) }) == -1
}

func printableVectorText(value string) string {
	if isPrintableUTF8(value) {
		return value
	}
	return fmt.Sprintf("0x%X", []byte(value))
}

func literalVecText(ctx context.Context, literalVec *plan.LiteralVec, complete bool) (text string, err error) {
	invalid := func() (string, error) {
		if complete {
			return "", moerr.NewInvalidInput(ctx, "literal vector cannot be serialized for EXPLAIN FORMAT=JSON")
		}
		return "<invalid-vector>", nil
	}
	if literalVec == nil {
		return invalid()
	}
	if literalVec.IsSerialized && !complete {
		return "[<opaque>]", nil
	}
	// Decoding is no-copy. Formatting never mutates the encoded source, and
	// malformed internal vectors must not escape the diagnostic boundary.
	defer func() {
		if recover() != nil {
			text, err = invalid()
		}
	}()
	vec := vector.NewVec(types.T_any.ToType(), nil)
	defer vec.Free(nil)
	if err := vec.UnmarshalBinary(literalVec.Data); err != nil {
		return invalid()
	}
	originalLen := vec.Length()
	if !complete {
		if originalLen > 16 {
			vec.SetLength(16)
		}
		text = printableVectorText(vec.String())
		if originalLen > 16 {
			text += fmt.Sprintf("... %v values", originalLen)
		}
		return text, nil
	}
	if literalVec.IsSerialized {
		typ := vec.GetType()
		if typ == nil {
			return invalid()
		}
		switch typ.Oid {
		case types.T_char, types.T_varchar, types.T_text, types.T_blob, types.T_binary, types.T_varbinary:
		default:
			return invalid()
		}
		values := make([]string, 0, originalLen)
		for i := 0; i < originalLen; i++ {
			if vec.IsNull(uint64(i)) {
				values = append(values, "NULL")
			} else {
				values = append(values, fmt.Sprintf("0x%X", []byte(vec.GetStringAt(i))))
			}
		}
		return fmt.Sprintf("serialized_vec(type=%d,width=%d,scale=%d,values=[%s])", typ.Oid, typ.Width, typ.Scale, strings.Join(values, ",")), nil
	}
	values := make([]string, 0, originalLen)
	for i := 0; i < originalLen; i++ {
		values = append(values, literalVecElementText(vec, i))
	}
	if originalLen == 1 {
		return values[0], nil
	}
	return "[" + strings.Join(values, ", ") + "]", nil
}

// literalVecElementText renders one element with the type and scale carried by
// the vector wire payload. Vector.String is a display helper, not a lossless
// plan format: it drops decimal scale, uses a timestamp display default, and
// leaves varlen element boundaries implicit. EXPLAIN must keep distinct plan
// values distinguishable, including NULLs and values beyond the truncation
// boundary.
func literalVecElementText(vec *vector.Vector, index int) string {
	if vec.IsNull(uint64(index)) {
		return "NULL"
	}
	typ := vec.GetType()
	if typ == nil {
		return "<invalid-vector>"
	}
	switch typ.Oid {
	case types.T_bool:
		return strconv.FormatBool(vector.GetFixedAtWithTypeCheck[bool](vec, index))
	case types.T_bit:
		return strconv.FormatUint(vector.GetFixedAtWithTypeCheck[uint64](vec, index), 10)
	case types.T_int8:
		return strconv.FormatInt(int64(vector.GetFixedAtWithTypeCheck[int8](vec, index)), 10)
	case types.T_int16:
		return strconv.FormatInt(int64(vector.GetFixedAtWithTypeCheck[int16](vec, index)), 10)
	case types.T_int32:
		return strconv.FormatInt(int64(vector.GetFixedAtWithTypeCheck[int32](vec, index)), 10)
	case types.T_int64:
		return strconv.FormatInt(vector.GetFixedAtWithTypeCheck[int64](vec, index), 10)
	case types.T_uint8:
		return strconv.FormatUint(uint64(vector.GetFixedAtWithTypeCheck[uint8](vec, index)), 10)
	case types.T_uint16:
		return strconv.FormatUint(uint64(vector.GetFixedAtWithTypeCheck[uint16](vec, index)), 10)
	case types.T_uint32:
		return strconv.FormatUint(uint64(vector.GetFixedAtWithTypeCheck[uint32](vec, index)), 10)
	case types.T_uint64:
		return strconv.FormatUint(vector.GetFixedAtWithTypeCheck[uint64](vec, index), 10)
	case types.T_float32:
		return strconv.FormatFloat(float64(vector.GetFixedAtWithTypeCheck[float32](vec, index)), 'g', -1, 32)
	case types.T_float64:
		return strconv.FormatFloat(vector.GetFixedAtWithTypeCheck[float64](vec, index), 'g', -1, 64)
	case types.T_bf16:
		return strconv.FormatFloat(float64(vector.GetFixedAtWithTypeCheck[types.BF16](vec, index).ToFloat32()), 'g', -1, 32)
	case types.T_float16:
		return strconv.FormatFloat(float64(vector.GetFixedAtWithTypeCheck[types.Float16](vec, index).ToFloat32()), 'g', -1, 32)
	case types.T_float8:
		return strconv.FormatFloat(float64(vector.GetFixedAtWithTypeCheck[types.Float8](vec, index).ToFloat32()), 'g', -1, 32)
	case types.T_float4:
		return strconv.FormatFloat(float64(vector.GetFixedAtWithTypeCheck[types.Float4](vec, index).ToFloat32()), 'g', -1, 32)
	case types.T_date:
		return vector.GetFixedAtWithTypeCheck[types.Date](vec, index).String()
	case types.T_datetime:
		return vector.GetFixedAtWithTypeCheck[types.Datetime](vec, index).String2(typ.Scale)
	case types.T_time:
		return vector.GetFixedAtWithTypeCheck[types.Time](vec, index).String2(typ.Scale)
	case types.T_timestamp:
		return vector.GetFixedAtWithTypeCheck[types.Timestamp](vec, index).String2(time.UTC, typ.Scale)
	case types.T_decimal64:
		return vector.GetFixedAtWithTypeCheck[types.Decimal64](vec, index).Format(typ.Scale)
	case types.T_decimal128:
		return vector.GetFixedAtWithTypeCheck[types.Decimal128](vec, index).Format(typ.Scale)
	case types.T_decimal256:
		return vector.GetFixedAtWithTypeCheck[types.Decimal256](vec, index).Format(typ.Scale)
	case types.T_enum:
		return vector.GetFixedAtWithTypeCheck[types.Enum](vec, index).String()
	case types.T_year:
		return vector.GetFixedAtWithTypeCheck[types.MoYear](vec, index).String()
	case types.T_uuid:
		return vector.GetFixedAtWithTypeCheck[types.Uuid](vec, index).String()
	case types.T_TS:
		return vector.GetFixedAtWithTypeCheck[types.TS](vec, index).String()
	case types.T_Rowid:
		return vector.GetFixedAtWithTypeCheck[types.Rowid](vec, index).String()
	case types.T_Blockid:
		blockID := vector.GetFixedAtWithTypeCheck[types.Blockid](vec, index)
		return blockID.String()
	case types.T_char, types.T_varchar, types.T_json, types.T_text, types.T_blob, types.T_datalink,
		types.T_geometry, types.T_geometry32:
		value := vec.GetStringAt(index)
		if isPrintableUTF8(value) {
			return strconv.Quote(value)
		}
		return fmt.Sprintf("0x%X", []byte(value))
	case types.T_binary, types.T_varbinary:
		return fmt.Sprintf("0x%X", []byte(vec.GetStringAt(index)))
	case types.T_array_float32:
		return fmt.Sprintf("%v", vector.GetArrayAt[float32](vec, index))
	case types.T_array_float64:
		return fmt.Sprintf("%v", vector.GetArrayAt[float64](vec, index))
	case types.T_array_bf16:
		return fmt.Sprintf("%v", vector.GetArrayAt[types.BF16](vec, index))
	case types.T_array_float16:
		return fmt.Sprintf("%v", vector.GetArrayAt[types.Float16](vec, index))
	case types.T_array_int8:
		return fmt.Sprintf("%v", vector.GetArrayAt[int8](vec, index))
	case types.T_array_uint8:
		return fmt.Sprintf("%v", vector.GetArrayAt[uint8](vec, index))
	case types.T_array_float8, types.T_array_float4:
		// vecf8/vecf4 render as their dequantized values; an invalid cell as its bytes.
		cell := vec.GetBytesAt(index)
		arr, err := types.BlockScaledToFloat32(cell)
		if err != nil {
			return fmt.Sprintf("0x%X", cell)
		}
		return fmt.Sprintf("%v", arr)
	default:
		return printableVectorText(fmt.Sprint(vec.String()))
	}
}

// geometryLiteralText renders a geometry literal's WKB payload as WKT so
// EXPLAIN output is human-readable and stable. If the payload cannot be
// decoded it falls back to a hex dump, which is at least printable.
func geometryLiteralText(typeID int32, payload string) string {
	b := []byte(payload)
	var (
		g   geo.Geometry
		err error
	)
	if typeID == int32(types.T_geometry32) {
		g, err = geo.ReadWKBFloat32(b)
	} else {
		g, err = geo.ReadWKB(b)
	}
	if err != nil {
		return fmt.Sprintf("0x%X", b)
	}
	return geo.WriteWKT(g)
}

func needSpecialHandling(funcExpr *plan.Function) bool {
	if funcExpr.Func.GetObjName() == "prefix_in" || funcExpr.Func.GetObjName() == "prefix_eq" || funcExpr.Func.GetObjName() == "prefix_between" || funcExpr.Func.GetObjName() == "prefix_in_range" {
		return true
	}
	if len(funcExpr.Args) > 1 {
		col := funcExpr.Args[0].GetCol()
		if col != nil && funcExpr.Args[1].GetCol() == nil {
			if strings.Contains(col.Name, catalog.PrefixCBColName) ||
				strings.Contains(col.Name, catalog.PrefixPriColName) {
				return true
			}
		}
	}
	return false
}

// explainFunctionName is the name a call shows: a user-defined
// aggregate's db.name rather than the aggregate that runs it.
func explainFunctionName(funcExpr *plan.Function) string {
	if uda := funcExpr.GetAggConfig().GetUda(); uda != nil {
		var def plan.UdaDefinition
		if def.Unmarshal(uda.Definition) == nil && def.Name != "" {
			return def.Name
		}
	}
	return funcExpr.Func.GetObjName()
}

// generator function expression(Expr_F) explain information
func funcExprExplain(ctx context.Context, funcExpr *plan.Function, Typ *plan.Type, options *ExplainOptions, buf *bytes.Buffer) error {
	// SysFunsAndOperatorsMap
	funcName := funcExpr.GetFunc().GetObjName()
	funcDef := funcExpr.GetFunc()

	layout, err := function.GetLayoutById(ctx, funcDef.Obj&function.DistinctMask)
	if err != nil {
		return moerr.NewInvalidInputf(ctx, "invalid function or opreator '%s'", funcName)
	}

	switch layout {
	case function.STANDARD_FUNCTION:
		if funcExpr.GetAggConfig().GetGroupConcat().GetConcatArgCount() > 0 {
			return explainOrderedGroupConcat(ctx, funcExpr, options, buf)
		}
		if funcExpr.GetAggConfig().GetPercentile().GetWithinGroup() {
			return explainOrderedPercentile(ctx, funcExpr, options, buf)
		}
		if uda := funcExpr.GetAggConfig().GetUda(); len(uda.GetOrder()) != 0 {
			if err := explainOrderedAggregate(ctx, funcExpr, int(uda.ArgCount), uda.Order, options, buf); err != nil {
				return err
			}
			buf.WriteString(")")
			return nil
		}
		buf.WriteString(explainFunctionName(funcExpr) + "(")
		if uint64(funcExpr.Func.Obj)&function.Distinct != 0 {
			buf.WriteString("DISTINCT ")
		}
		if needSpecialHandling(funcExpr) && (options == nil || !options.CompleteLiteralVectors) {
			//contains invisible character, need special handling
			err = describeExpr(ctx, funcExpr.Args[0], options, buf)
			if err != nil {
				return err
			}
		} else if args := plan2.AggregateCallArgs(funcExpr); len(args) > 0 {
			var first = true
			for _, v := range args {
				if !first {
					buf.WriteString(", ")
				}
				first = false
				err = describeExpr(ctx, v, options, buf)
				if err != nil {
					return err
				}
			}
		}
		buf.WriteString(")")
		if k := funcExpr.GetValueIndex(); k > 0 {
			// f(x).k: the value the call picks
			buf.WriteString("." + strconv.Itoa(int(k)))
		}
	case function.UNARY_ARITHMETIC_OPERATOR:
		var opertator string
		if funcExpr.Func.GetObjName() == "UNARY_PLUS" {
			opertator = "+"
		} else {
			opertator = "-"
		}
		buf.WriteString("(" + opertator)
		err = describeExpr(ctx, funcExpr.Args[0], options, buf)
		if err != nil {
			return err
		}
		buf.WriteString(")")
	case function.UNARY_LOGICAL_OPERATOR:
		buf.WriteString("(" + funcExpr.Func.GetObjName() + " ")
		err = describeExpr(ctx, funcExpr.Args[0], options, buf)
		if err != nil {
			return err
		}
		buf.WriteString(")")
		//result += "(" + funcExpr.Func.GetObjName() + " " + describeExpr + ")"
	case function.BINARY_ARITHMETIC_OPERATOR:
		fallthrough
	case function.BINARY_LOGICAL_OPERATOR:
		fallthrough
	case function.COMPARISON_OPERATOR:
		buf.WriteString("(")
		err = describeExpr(ctx, funcExpr.Args[0], options, buf)
		if err != nil {
			return err
		}
		buf.WriteString(" " + funcExpr.Func.GetObjName() + " ")
		if !needSpecialHandling(funcExpr) || (options != nil && options.CompleteLiteralVectors) {
			err = describeExpr(ctx, funcExpr.Args[1], options, buf)
			if err != nil {
				return err
			}
			if len(funcExpr.Args) == 3 && (strings.EqualFold(funcName, "like") || strings.EqualFold(funcName, "ilike")) {
				buf.WriteString(" ESCAPE ")
				err = describeExpr(ctx, funcExpr.Args[2], options, buf)
				if err != nil {
					return err
				}
			}
		}
		buf.WriteString(")")
	case function.MULTIARY_LOGICAL_OPERATOR:
		buf.WriteString("(")
		err = describeExpr(ctx, funcExpr.Args[0], options, buf)
		if err != nil {
			return err
		}
		for i := 1; i < len(funcExpr.Args); i++ {
			buf.WriteString(" " + funcExpr.Func.GetObjName() + " ")
			err = describeExpr(ctx, funcExpr.Args[i], options, buf)
			if err != nil {
				return err
			}
		}
		buf.WriteString(")")
	case function.CAST_EXPRESSION:
		buf.WriteString(funcName)
		buf.WriteString("(")
		err = describeExpr(ctx, funcExpr.Args[0], options, buf)
		if err != nil {
			return err
		}
		tt := types.T(Typ.Id)
		if tt.IsDecimal() {
			fmt.Fprintf(buf, " AS %s(%d, %d))", tt.String(), Typ.Width, Typ.Scale)
		} else {
			fmt.Fprintf(buf, " AS %s)", tt.String())
		}
	case function.CASE_WHEN_EXPRESSION:
		// TODO need rewrite to deal with case is nil
		buf.WriteString("CASE")
		// case when expression has two part(case when condition and else exression)
		condSize := len(funcExpr.Args) - 1
		for i := 0; i < condSize; i += 2 {
			whenExpr := funcExpr.Args[i]
			thenExpr := funcExpr.Args[i+1]
			buf.WriteString(" WHEN ")
			err = describeExpr(ctx, whenExpr, options, buf)
			if err != nil {
				return err
			}
			buf.WriteString(" THEN ")
			err = describeExpr(ctx, thenExpr, options, buf)
			if err != nil {
				return err
			}
		}

		if len(funcExpr.Args)%2 == 1 {
			lastIndex := len(funcExpr.Args) - 1
			elseExpr := funcExpr.Args[lastIndex]
			// get else expression
			buf.WriteString(" ELSE ")
			err = describeExpr(ctx, elseExpr, options, buf)
			if err != nil {
				return err
			}
		}
		buf.WriteString(" END")
	case function.BETWEEN_AND_EXPRESSION:
		err = describeExpr(ctx, funcExpr.Args[0], options, buf)
		if err != nil {
			return err
		}
		buf.WriteString(" BETWEEN ")
		err = describeExpr(ctx, funcExpr.Args[1], options, buf)
		if err != nil {
			return err
		}
		buf.WriteString(" AND ")
		err = describeExpr(ctx, funcExpr.Args[2], options, buf)
		if err != nil {
			return err
		}
	case function.IN_PREDICATE:
		if len(funcExpr.Args) != 2 {
			panic("Nested query predicate,such as in,exist,all,any parameter number error!")
		}
		err = describeExpr(ctx, funcExpr.Args[0], options, buf)
		if err != nil {
			return err
		}
		buf.WriteString(" " + funcExpr.Func.GetObjName() + " (")
		if !needSpecialHandling(funcExpr) || (options != nil && options.CompleteLiteralVectors) {
			err = describeExpr(ctx, funcExpr.Args[1], options, buf)
			if err != nil {
				return err
			}
		} else {
			// A hidden-key value is deliberately redacted. An empty pair of
			// parentheses would instead suggest an empty IN set.
			buf.WriteString("<opaque>")
		}
		buf.WriteString(")")
	case function.EXISTS_ANY_PREDICATE:
		buf.WriteString(funcExpr.Func.GetObjName() + "(")
		err = describeExpr(ctx, funcExpr.Args[0], options, buf)
		if err != nil {
			return err
		}
		buf.WriteString(")")
	case function.IS_EXPRESSION:
		buf.WriteString("(")
		err := describeExpr(ctx, funcExpr.Args[0], options, buf)
		if err != nil {
			return err
		}
		buf.WriteString(fmt.Sprintf(" IS %s)", strings.ToUpper(funcExpr.Func.GetObjName()[2:])))
	case function.IS_NOT_EXPRESSION:
		buf.WriteString("(")
		err := describeExpr(ctx, funcExpr.Args[0], options, buf)
		if err != nil {
			return err
		}
		buf.WriteString(fmt.Sprintf(" IS NOT %s)", strings.ToUpper(funcExpr.Func.GetObjName()[5:])))
	case function.NOPARAMETER_FUNCTION:
		buf.WriteString(funcExpr.Func.GetObjName())
	case function.DATE_INTERVAL_EXPRESSION:
		buf.WriteString(funcExpr.Func.GetObjName() + " ")
		err = describeExpr(ctx, funcExpr.Args[0], options, buf)
		if err != nil {
			return err
		}
	case function.EXTRACT_FUNCTION:
		buf.WriteString(funcExpr.Func.GetObjName() + "(")
		err = describeExpr(ctx, funcExpr.Args[0], options, buf)
		if err != nil {
			return err
		}
		buf.WriteString(" from ")
		err = describeExpr(ctx, funcExpr.Args[1], options, buf)
		if err != nil {
			return err
		}
		buf.WriteString(")")
	case function.POSITION_FUNCTION:
		buf.WriteString(funcExpr.Func.GetObjName() + "(")
		err = describeExpr(ctx, funcExpr.Args[0], options, buf)
		if err != nil {
			return err
		}
		buf.WriteString(" in ")
		err = describeExpr(ctx, funcExpr.Args[1], options, buf)
		if err != nil {
			return err
		}
		buf.WriteString(")")
	case function.UNKNOW_KIND_FUNCTION:
		// Only the sequence functions (NEXTVAL/SETVAL/CURRVAL/LASTVAL) use
		// this layout. They are ordinary calls from EXPLAIN's point of view;
		// failing here rejected valid DISTINCT/GROUP BY plans (#30366).
		buf.WriteString(funcExpr.Func.GetObjName() + "(")
		for i := range funcExpr.Args {
			if i > 0 {
				buf.WriteString(",")
			}
			err = describeExpr(ctx, funcExpr.Args[i], options, buf)
			if err != nil {
				return err
			}
		}
		buf.WriteString(")")
	}
	return nil
}

func explainOrderedPercentile(
	ctx context.Context,
	funcExpr *plan.Function,
	options *ExplainOptions,
	buf *bytes.Buffer,
) error {
	cfg := funcExpr.GetAggConfig().GetPercentile()
	if len(funcExpr.Args) != 1 || cfg == nil || cfg.Fraction == nil {
		return moerr.NewInvalidInput(ctx, "invalid ordered percentile arguments")
	}
	buf.WriteString(funcExpr.Func.GetObjName())
	buf.WriteString("(")
	if err := describeExpr(ctx, cfg.Fraction, options, buf); err != nil {
		return err
	}
	buf.WriteString(") WITHIN GROUP (ORDER BY ")
	if err := describeExpr(ctx, funcExpr.Args[0], options, buf); err != nil {
		return err
	}
	if cfg.Descending {
		buf.WriteString(" DESC")
	} else {
		buf.WriteString(" ASC")
	}
	buf.WriteString(")")
	return nil
}

func explainOrderedGroupConcat(
	ctx context.Context,
	funcExpr *plan.Function,
	options *ExplainOptions,
	buf *bytes.Buffer,
) error {
	cfg := funcExpr.GetAggConfig().GetGroupConcat()
	if err := explainOrderedAggregate(ctx, funcExpr, int(cfg.GetConcatArgCount()), cfg.Order, options, buf); err != nil {
		return err
	}
	buf.WriteString(" SEPARATOR '")
	buf.WriteString(strings.ReplaceAll(cfg.Separator, "'", "''"))
	buf.WriteString("')")
	return nil
}

// explainOrderedAggregate writes, of an aggregate call whose first argCount
// arguments are the aggregate's, its name, those arguments and its ORDER BY,
// leaving the parenthesis open.
func explainOrderedAggregate(
	ctx context.Context,
	funcExpr *plan.Function,
	argCount int,
	order []*plan.AggregateOrderKey,
	options *ExplainOptions,
	buf *bytes.Buffer,
) error {
	name := explainFunctionName(funcExpr)
	if argCount < 1 || argCount > len(funcExpr.Args) || len(order) == 0 {
		return moerr.NewInvalidInputf(ctx, "invalid %s order config", name)
	}
	for _, key := range order {
		if int(key.ArgIndex) >= len(funcExpr.Args) {
			return moerr.NewInvalidInputf(ctx, "invalid %s order argument index", name)
		}
	}

	buf.WriteString(name)
	buf.WriteString("(")
	if uint64(funcExpr.Func.Obj)&function.Distinct != 0 {
		buf.WriteString("DISTINCT ")
	}
	for i := 0; i < argCount; i++ {
		if i > 0 {
			buf.WriteString(", ")
		}
		if err := describeExpr(ctx, funcExpr.Args[i], options, buf); err != nil {
			return err
		}
	}
	buf.WriteString(" ORDER BY ")
	for i, key := range order {
		if i > 0 {
			buf.WriteString(", ")
		}
		if err := describeExpr(ctx, funcExpr.Args[key.ArgIndex], options, buf); err != nil {
			return err
		}
		flag := plan.OrderBySpec_OrderByFlag(key.Flag)
		if flag&plan.OrderBySpec_DESC != 0 {
			buf.WriteString(" DESC")
		} else {
			buf.WriteString(" ASC")
		}
		if flag&plan.OrderBySpec_NULLS_FIRST != 0 {
			buf.WriteString(" NULLS FIRST")
		} else if flag&plan.OrderBySpec_NULLS_LAST != 0 {
			buf.WriteString(" NULLS LAST")
		}
	}
	return nil
}
