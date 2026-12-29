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

package function

import (
	"bytes"
	"fmt"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/assertx"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/geo"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// geometryComparisonWKT normalizes a geometry payload (WKB or legacy WKT/EWKT
// text) to canonical WKT so geometry test expectations written as WKT compare
// equal to WKB-encoded results.
func geometryComparisonWKT(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	var (
		g   geo.Geometry
		err error
	)
	if payloadIsWKB(b) {
		g, err = geo.ReadWKB(b)
		if err != nil {
			// float32-coordinate WKB (GEOMETRY32)
			g, err = geo.ReadWKBFloat32(b)
		}
	} else {
		s, _, _ := stripEWKTSRID(strings.TrimSpace(string(b)))
		g, err = geo.ParseWKT(s)
	}
	if err != nil {
		return string(b)
	}
	return geo.WriteWKT(g)
}

type fEvalFn func(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error

type FunctionTestCase struct {
	proc       *process.Process
	parameters []*vector.Vector
	result     vector.FunctionResultWrapper
	expected   FunctionTestResult
	fn         fEvalFn
	fnLength   int
}

// FunctionTestInput
// the values should fit to typ.
// for example:
// if typ is int64, the values should be []int64
// if your typ is string type (varchar or others), the values should be []string.
type FunctionTestInput struct {
	typ      types.Type
	values   any
	nullList []bool
	isConst  bool
}

// FunctionTestResult
// the wanted should fit to typ.
// for example:
// if typ is int64, the wanted should be []int64
// if your typ is string type (varchar or others), the wanted should be []string.
type FunctionTestResult struct {
	typ      types.Type
	wantErr  bool
	wanted   any
	nullList []bool
}

func NewFunctionTestInput(typ types.Type, values any, nullList []bool) FunctionTestInput {
	return FunctionTestInput{
		typ:      typ,
		values:   values,
		nullList: nullList,
	}
}

func NewFunctionTestConstInput(typ types.Type, values any, nullList []bool) FunctionTestInput {
	return FunctionTestInput{
		typ:      typ,
		values:   values,
		nullList: nullList,
		isConst:  true,
	}
}

func NewFunctionTestResult(typ types.Type, wantErr bool, wanted any, nullList []bool) FunctionTestResult {
	return FunctionTestResult{
		typ:      typ,
		wantErr:  wantErr,
		wanted:   wanted,
		nullList: nullList,
	}
}

// NewFunctionTestCase prepares the input vectors for one function call.
func NewFunctionTestCase(
	proc *process.Process,
	inputs []FunctionTestInput,
	wanted FunctionTestResult,
	fn fEvalFn) FunctionTestCase {
	f := FunctionTestCase{proc: proc}
	mp := proc.Mp()
	f.parameters = make([]*vector.Vector, len(inputs))
	for i, in := range inputs {
		f.parameters[i] = newVectorByType(mp, in.typ, in.values, testNulls(in.nullList))
		if in.isConst {
			f.parameters[i].SetClass(vector.CONSTANT)
		}
	}
	f.result = vector.NewFunctionResultWrapper(wanted.typ, mp)
	// Leading constants broadcast over the first data column. A type-only
	// argument (such as the CAST target) has no rows of its own.
	f.fnLength = 1
	if len(f.parameters) > 0 {
		f.fnLength = f.parameters[0].Length()
		for _, v := range f.parameters {
			if !v.IsConst() && v.Length() > 0 {
				f.fnLength = v.Length()
				break
			}
		}
	}
	f.expected = wanted
	f.fn = fn
	return f
}

func (fc *FunctionTestCase) GetResultVectorDirectly() *vector.Vector {
	return fc.result.GetResultVector()
}

// Run evaluates the function and checks each result row.
func (fc *FunctionTestCase) Run() (succeed bool, errInfo string) {
	err := fc.result.PreExtendAndReset(fc.fnLength)
	if err != nil {
		panic(err)
	}

	err = fc.fn(fc.parameters, fc.result, fc.proc, fc.fnLength, nil)
	if err != nil {
		if fc.expected.wantErr {
			return true, ""
		}
		return false, fmt.Sprintf("unexpected function error: %v", err)
	}
	if fc.expected.wantErr {
		return false, "expected an error, got nil"
	}
	v := fc.result.GetResultVector()
	if fc.fnLength != v.Length() {
		return false, fmt.Sprintf("expected %d result rows, got %d", fc.fnLength, v.Length())
	}
	if v.GetType().Oid != fc.expected.typ.Oid {
		return false, fmt.Sprintf("expected result type %s, got %s", fc.expected.typ,
			v.GetType())
	}
	want := newVectorByType(fc.proc.Mp(), fc.expected.typ, fc.expected.wanted, testNulls(fc.expected.nullList))
	defer want.Free(fc.proc.Mp())
	if want.Length() != fc.fnLength {
		return false, fmt.Sprintf("expected vector length %d differs from input length %d", want.Length(), fc.fnLength)
	}
	return compareFunctionResult(want, v)
}

func testNulls(mask []bool) *nulls.Nulls {
	if len(mask) == 0 {
		return nil
	}
	n := nulls.NewWithSize(len(mask))
	for i, isNull := range mask {
		if isNull {
			n.Add(uint64(i))
		}
	}
	return n
}

func compareFunctionResult(want, got *vector.Vector) (bool, string) {
	switch got.GetType().Oid {
	case types.T_bool:
		return compareFixedResult[bool](want, got)
	case types.T_int8:
		return compareFixedResult[int8](want, got)
	case types.T_int16:
		return compareFixedResult[int16](want, got)
	case types.T_int32:
		return compareFixedResult[int32](want, got)
	case types.T_int64:
		return compareFixedResult[int64](want, got)
	case types.T_uint8:
		return compareFixedResult[uint8](want, got)
	case types.T_uint16:
		return compareFixedResult[uint16](want, got)
	case types.T_uint32:
		return compareFixedResult[uint32](want, got)
	case types.T_bit, types.T_uint64:
		return compareFixedResult[uint64](want, got)
	case types.T_float32:
		return compareFixedResult[float32](want, got)
	case types.T_float64:
		expected := vector.GenerateFunctionFixedTypeParameter[float64](want)
		actual := vector.GenerateFunctionFixedTypeParameter[float64](got)
		return compareResultRows(got.Length(), expected.GetValue, actual.GetValue, assertx.InEpsilonF64)
	case types.T_decimal64:
		return compareFixedResult[types.Decimal64](want, got)
	case types.T_decimal128:
		return compareFixedResult[types.Decimal128](want, got)
	case types.T_decimal256:
		return compareFixedResult[types.Decimal256](want, got)
	case types.T_date:
		return compareFixedResult[types.Date](want, got)
	case types.T_datetime:
		return compareFixedResult[types.Datetime](want, got)
	case types.T_time:
		return compareFixedResult[types.Time](want, got)
	case types.T_timestamp:
		return compareFixedResult[types.Timestamp](want, got)
	case types.T_enum:
		return compareFixedResult[types.Enum](want, got)
	case types.T_uuid:
		return compareFixedResult[types.Uuid](want, got)
	case types.T_TS:
		return compareFixedResult[types.TS](want, got)
	case types.T_Rowid:
		return compareFixedResult[types.Rowid](want, got)
	case types.T_Blockid:
		return compareFixedResult[types.Blockid](want, got)
	case types.T_year:
		return compareFixedResult[types.MoYear](want, got)
	case types.T_geometry, types.T_geometry32, types.T_char, types.T_varchar, types.T_binary, types.T_varbinary,
		types.T_blob, types.T_text, types.T_datalink, types.T_json, types.T_array_float32, types.T_array_float64,
		types.T_array_bf16, types.T_array_float16, types.T_array_int8, types.T_array_uint8:
		expected := vector.GenerateFunctionStrParameter(want)
		actual := vector.GenerateFunctionStrParameter(got)
		return compareResultRows(got.Length(), expected.GetStrValue, actual.GetStrValue, func(a, b []byte) bool {
			switch got.GetType().Oid {
			case types.T_geometry, types.T_geometry32:
				return geometryComparisonWKT(a) == geometryComparisonWKT(b)
			case types.T_array_float32:
				return types.ArrayCompare(types.BytesToArray[float32](a), types.BytesToArray[float32](b)) == 0
			case types.T_array_float64:
				return assertx.InEpsilonF64Slice(types.BytesToArray[float64](a), types.BytesToArray[float64](b))
			default:
				return bytes.Equal(a, b)
			}
		})
	default:
		panic(fmt.Sprintf("unsupported result type %s for function ut framework", got.GetType()))
	}
}

func compareFixedResult[T types.FixedSizeTExceptStrType](want, got *vector.Vector) (bool, string) {
	expected := vector.GenerateFunctionFixedTypeParameter[T](want)
	actual := vector.GenerateFunctionFixedTypeParameter[T](got)
	return compareResultRows(got.Length(), expected.GetValue, actual.GetValue, func(a, b T) bool { return a == b })
}

func compareResultRows[T any](length int, expected, actual func(uint64) (T, bool), equal func(T, T) bool) (bool, string) {
	for i := range uint64(length) {
		want, wantNull := expected(i)
		got, gotNull := actual(i)
		switch {
		case wantNull && gotNull:
			continue
		case wantNull:
			return false, fmt.Sprintf("row %d expected NULL, got %v", i+1, got)
		case gotNull:
			return false, fmt.Sprintf("row %d expected %v, got NULL", i+1, want)
		case !equal(want, got):
			return false, fmt.Sprintf("row %d expected %v, got %v", i+1, want, got)
		}
	}
	return true, ""
}

// DebugRun will not run the compare logic for function result but return the result vector directly.
func (fc *FunctionTestCase) DebugRun() (*vector.Vector, error) {
	err := fc.fn(fc.parameters, fc.result, fc.proc, fc.fnLength, nil)
	return fc.result.GetResultVector(), err
}

// BenchMarkRun will run the function case N times without correctness check for result.
func (fc *FunctionTestCase) BenchMarkRun() error {
	num := 100000
	for num > 0 {
		num--
		err := fc.fn(fc.parameters, fc.result, fc.proc, fc.fnLength, nil)
		// XXX maybe free is unnecessary.
		typ := fc.result.GetResultVector().GetType()
		fc.result.GetResultVector().Reset(*typ)
		if err != nil {
			return err
		}
	}
	return nil
}

func newVectorByType(mp *mpool.MPool, typ types.Type, val any, nsp *nulls.Nulls) *vector.Vector {
	vec := vector.NewVec(typ)
	var err error
	switch typ.Oid {
	case types.T_bool:
		err = vector.AppendFixedList(vec, val.([]bool), nil, mp)
	case types.T_bit:
		err = vector.AppendFixedList(vec, val.([]uint64), nil, mp)
	case types.T_int8:
		err = vector.AppendFixedList(vec, val.([]int8), nil, mp)
	case types.T_int16:
		err = vector.AppendFixedList(vec, val.([]int16), nil, mp)
	case types.T_int32:
		err = vector.AppendFixedList(vec, val.([]int32), nil, mp)
	case types.T_int64:
		err = vector.AppendFixedList(vec, val.([]int64), nil, mp)
	case types.T_uint8:
		err = vector.AppendFixedList(vec, val.([]uint8), nil, mp)
	case types.T_uint16:
		err = vector.AppendFixedList(vec, val.([]uint16), nil, mp)
	case types.T_uint32:
		err = vector.AppendFixedList(vec, val.([]uint32), nil, mp)
	case types.T_uint64:
		err = vector.AppendFixedList(vec, val.([]uint64), nil, mp)
	case types.T_float32:
		err = vector.AppendFixedList(vec, val.([]float32), nil, mp)
	case types.T_float64:
		err = vector.AppendFixedList(vec, val.([]float64), nil, mp)
	case types.T_decimal64:
		err = vector.AppendFixedList(vec, val.([]types.Decimal64), nil, mp)
	case types.T_decimal128:
		err = vector.AppendFixedList(vec, val.([]types.Decimal128), nil, mp)
	case types.T_decimal256:
		err = vector.AppendFixedList(vec, val.([]types.Decimal256), nil, mp)
	case types.T_date:
		err = vector.AppendFixedList(vec, val.([]types.Date), nil, mp)
	case types.T_datetime:
		err = vector.AppendFixedList(vec, val.([]types.Datetime), nil, mp)
	case types.T_time:
		err = vector.AppendFixedList(vec, val.([]types.Time), nil, mp)
	case types.T_timestamp:
		err = vector.AppendFixedList(vec, val.([]types.Timestamp), nil, mp)
	case types.T_char, types.T_varchar, types.T_binary, types.T_varbinary, types.T_blob, types.T_text, types.T_datalink, types.T_geometry, types.T_geometry32:
		err = vector.AppendStringList(vec, val.([]string), nil, mp)
	case types.T_array_float32:
		err = vector.AppendArrayList[float32](vec, val.([][]float32), nil, mp)
	case types.T_array_float64:
		err = vector.AppendArrayList[float64](vec, val.([][]float64), nil, mp)
	case types.T_array_bf16:
		err = vector.AppendArrayList[types.BF16](vec, val.([][]types.BF16), nil, mp)
	case types.T_array_float16:
		err = vector.AppendArrayList[types.Float16](vec, val.([][]types.Float16), nil, mp)
	case types.T_array_int8:
		err = vector.AppendArrayList[int8](vec, val.([][]int8), nil, mp)
	case types.T_array_uint8:
		err = vector.AppendArrayList[uint8](vec, val.([][]uint8), nil, mp)
	case types.T_uuid:
		err = vector.AppendFixedList(vec, val.([]types.Uuid), nil, mp)
	case types.T_TS:
		err = vector.AppendFixedList(vec, val.([]types.TS), nil, mp)
	case types.T_Rowid:
		err = vector.AppendFixedList(vec, val.([]types.Rowid), nil, mp)
	case types.T_Blockid:
		err = vector.AppendFixedList(vec, val.([]types.Blockid), nil, mp)
	case types.T_json:
		err = vector.AppendStringList(vec, val.([]string), nil, mp)
	case types.T_enum:
		err = vector.AppendFixedList(vec, val.([]types.Enum), nil, mp)
	case types.T_year:
		err = vector.AppendFixedList(vec, val.([]types.MoYear), nil, mp)
	default:
		panic(fmt.Sprintf("function test framework do not support typ %s", typ))
	}
	if err != nil {
		vec.Free(mp)
		panic(fmt.Sprintf("building %s test vector failed: %v", typ, err))
	}
	vec.SetNulls(nsp)
	return vec
}
