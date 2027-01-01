// Copyright 2022 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package frontend

import (
	"context"
	"fmt"
	"math"
	bits2 "math/bits"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fulltext"
	"github.com/matrixorigin/matrixone/pkg/fulltext2"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/util/gpumode"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// defaultLockWaitTimeoutSeconds is the transitional frontend fallback. Long
// internal jobs should supply a task-owned deadline instead of relying on it.
const defaultLockWaitTimeoutSeconds int64 = defines.DefaultLockWaitTimeoutSeconds

const (
	groupConcatMaxLenVariable = "group_concat_max_len"
	groupConcatMaxLenMinimum  = 4
)

var (
	errorConvertToBoolFailed                   = moerr.NewInternalError(context.Background(), "convert to the system variable bool type failed")
	errorConvertToIntFailed                    = moerr.NewInternalError(context.Background(), "convert to the system variable int type failed")
	errorConvertToUintFailed                   = moerr.NewInternalError(context.Background(), "convert to the system variable uint type failed")
	errorConvertToDoubleFailed                 = moerr.NewInternalError(context.Background(), "convert to the system variable double type failed")
	errorConvertToEnumFailed                   = moerr.NewInternalError(context.Background(), "convert to the system variable enum type failed")
	errorConvertToSetFailed                    = moerr.NewInternalError(context.Background(), "convert to the system variable set type failed")
	errorConvertToStringFailed                 = moerr.NewInternalError(context.Background(), "convert to the system variable string type failed")
	errorConvertToNullFailed                   = moerr.NewInternalError(context.Background(), "convert to the system variable null type failed")
	errorConvertFromStringToBoolFailedFormat   = "convert from string %s to the system variable bool type failed"
	errorConvertFromStringToIntFailedFormat    = "convert from string %s to the system variable int type failed"
	errorConvertFromStringToUintFailedFormat   = "convert from string %s to the system variable uint type failed"
	errorConvertFromStringToDoubleFailedFormat = "convert from string %s to the system variable double type failed"
	errorConvertFromStringToEnumFailedFormat   = "convert from string %s to the system variable enum type failed"
	errorConvertFromStringToSetFailedFormat    = "convert from string %s to the system variable set type failed"
	errorConvertFromStringToNullFailedFormat   = "convert from string %s  to the system variable null type failed"
)

func getErrorConvertFromStringToBoolFailed(str string) error {
	return moerr.NewInternalErrorf(context.Background(), errorConvertFromStringToBoolFailedFormat, str)
}

func getErrorConvertFromStringToIntFailed(str string) error {
	return moerr.NewInternalErrorf(context.Background(), errorConvertFromStringToIntFailedFormat, str)
}

func getErrorConvertFromStringToUintFailed(str string) error {
	return moerr.NewInternalErrorf(context.Background(), errorConvertFromStringToUintFailedFormat, str)
}

func getErrorConvertFromStringToDoubleFailed(str string) error {
	return moerr.NewInternalErrorf(context.Background(), errorConvertFromStringToDoubleFailedFormat, str)
}

func getErrorConvertFromStringToEnumFailed(str string) error {
	return moerr.NewInternalErrorf(context.Background(), errorConvertFromStringToEnumFailedFormat, str)
}

func getErrorConvertFromStringToSetFailed(str string) error {
	return moerr.NewInternalErrorf(context.Background(), errorConvertFromStringToSetFailedFormat, str)
}

func getErrorConvertFromStringToNullFailed(str string) error {
	return moerr.NewInternalErrorf(context.Background(), errorConvertFromStringToNullFailedFormat, str)
}

// normalizeGroupConcatMaxLenValue implements the assignment-specific part of
// MySQL's group_concat_max_len contract. The registered type is unsigned so
// values above math.MaxInt64 remain representable; values below the MySQL
// minimum are clamped here so the setter can publish the corresponding
// ER_TRUNCATED_WRONG_VALUE warning only after the assignment succeeds.
func normalizeGroupConcatMaxLenValue(value interface{}) (interface{}, bool) {
	switch v := value.(type) {
	case int:
		if v < groupConcatMaxLenMinimum {
			return uint64(groupConcatMaxLenMinimum), true
		}
	case uint:
		if v < groupConcatMaxLenMinimum {
			return uint64(groupConcatMaxLenMinimum), true
		}
	case int8:
		if v < groupConcatMaxLenMinimum {
			return uint64(groupConcatMaxLenMinimum), true
		}
	case uint8:
		if v < groupConcatMaxLenMinimum {
			return uint64(groupConcatMaxLenMinimum), true
		}
	case int16:
		if v < groupConcatMaxLenMinimum {
			return uint64(groupConcatMaxLenMinimum), true
		}
	case uint16:
		if v < groupConcatMaxLenMinimum {
			return uint64(groupConcatMaxLenMinimum), true
		}
	case int32:
		if v < groupConcatMaxLenMinimum {
			return uint64(groupConcatMaxLenMinimum), true
		}
	case uint32:
		if v < groupConcatMaxLenMinimum {
			return uint64(groupConcatMaxLenMinimum), true
		}
	case int64:
		if v < groupConcatMaxLenMinimum {
			return uint64(groupConcatMaxLenMinimum), true
		}
	case uint64:
		if v < groupConcatMaxLenMinimum {
			return uint64(groupConcatMaxLenMinimum), true
		}
	case float32:
		f := float64(v)
		if !math.IsNaN(f) && !math.IsInf(f, 0) && f == math.Trunc(f) && f < float64(groupConcatMaxLenMinimum) {
			return uint64(groupConcatMaxLenMinimum), true
		}
	case float64:
		if !math.IsNaN(v) && !math.IsInf(v, 0) && v == math.Trunc(v) && v < float64(groupConcatMaxLenMinimum) {
			return uint64(groupConcatMaxLenMinimum), true
		}
	case string:
		unsignedValue := strings.TrimPrefix(v, "+")
		if parsed, err := strconv.ParseUint(unsignedValue, 10, 64); err == nil {
			if parsed < groupConcatMaxLenMinimum {
				return uint64(groupConcatMaxLenMinimum), true
			}
			// SystemVariableUintType.Convert intentionally accepts numeric
			// values, not strings. Preserve the existing SET '5' behavior by
			// converting a valid string before it reaches that type.
			return parsed, false
		}
		if parsed, err := strconv.ParseInt(v, 10, 64); err == nil && parsed < int64(groupConcatMaxLenMinimum) {
			return uint64(groupConcatMaxLenMinimum), true
		}
	}
	return value, false
}

func groupConcatMaxLenAsUint64(value interface{}) (uint64, bool) {
	switch v := value.(type) {
	case uint64:
		return v, true
	case int64:
		if v >= 0 {
			return uint64(v), true
		}
	}
	return 0, false
}

func groupConcatMaxLenTruncationWarning(value interface{}) string {
	return fmt.Sprintf("Truncated incorrect %s value: '%v'", groupConcatMaxLenVariable, value)
}

func errorConfigDoesNotExist() string { return "the config variable does not exist" }

func errorSystemVariableDoesNotExist() string { return "the system variable does not exist" }

func errorSystemVariableIsSession() string { return "the system variable is session" }

func errorSystemVariableIsGlobal() string { return "the system variable is global" }

func errorSystemVariableIsReadOnly() string { return "the system variable is read only" }

func errorUserVariableDoesNotExist() string { return "the user variable %s does not exist" }

type Scope int

const (
	ScopeGlobal  Scope = iota //it is only in global
	ScopeSession              //it is only in session
	ScopeBoth                 //it is both in global and session
)

func (s Scope) String() string {
	switch s {
	case ScopeGlobal:
		return "GLOBAL"
	case ScopeSession:
		return "SESSION"
	case ScopeBoth:
		return "GLOBAL, SESSION"
	default:
		return "UNKNOWN_SYSTEM_SCOPE"
	}
}

type SystemVariableType interface {
	fmt.Stringer

	// Convert the value to another value of the type
	Convert(value interface{}) (interface{}, error)

	// Type gets the type in the computation engine
	Type() types.T

	// MysqlType gets the mysql type
	MysqlType() defines.MysqlType

	// Zero gets the zero value for the type
	Zero() interface{}

	// Convert the value from string to another value of the type
	ConvertFromString(value string) (interface{}, error)
}

var _ SystemVariableType = SystemVariableBoolType{}
var _ SystemVariableType = SystemVariableIntType{}
var _ SystemVariableType = SystemVariableUintType{}
var _ SystemVariableType = SystemVariableDoubleType{}
var _ SystemVariableType = SystemVariableEnumType{}
var _ SystemVariableType = SystemVariableSetType{}
var _ SystemVariableType = SystemVariableStringType{}
var _ SystemVariableType = SystemVariableLocaleType{}
var _ SystemVariableType = SystemVariableNullType{}

type SystemVariableNullType struct {
}

func (svnt SystemVariableNullType) String() string {
	return "NULL"
}

func (svnt SystemVariableNullType) Convert(value interface{}) (interface{}, error) {
	if value != nil {
		return nil, errorConvertToNullFailed
	}
	return nil, nil
}

func (svnt SystemVariableNullType) Type() types.T {
	return types.T_any
}

func (svnt SystemVariableNullType) MysqlType() defines.MysqlType {
	return defines.MYSQL_TYPE_NULL
}

func (svnt SystemVariableNullType) Zero() interface{} {
	return nil
}

func (svnt SystemVariableNullType) ConvertFromString(value string) (interface{}, error) {
	if len(value) != 0 {
		return nil, getErrorConvertFromStringToNullFailed(value)
	}
	return nil, nil
}

type SystemVariableBoolType struct{}

func (svbt SystemVariableBoolType) String() string {
	return "BOOL"
}

func (svbt SystemVariableBoolType) Convert(value interface{}) (interface{}, error) {
	cv1 := func(x int8) (interface{}, error) {
		if x == 0 || x == 1 {
			return x, nil
		}
		return nil, errorConvertToBoolFailed
	}
	cv2 := func(x float64) (interface{}, error) {
		xx := int64(x)
		rxx := float64(xx)
		if x == rxx {
			return cv1(int8(xx))
		}
		return nil, errorConvertToBoolFailed
	}
	cv3 := func(x string) (interface{}, error) {
		switch strings.ToLower(x) {
		case "on", "true", "1":
			return int8(1), nil
		case "off", "false", "0":
			return int8(0), nil
		}
		return nil, errorConvertToBoolFailed
	}
	switch v := value.(type) {
	case int:
		return cv1(int8(v))
	case uint:
		return cv1(int8(v))
	case int8:
		return cv1(v)
	case int16:
		return cv1(int8(v))
	case uint16:
		return cv1(int8(v))
	case int32:
		return cv1(int8(v))
	case uint32:
		return cv1(int8(v))
	case int64:
		return cv1(int8(v))
	case uint64:
		return cv1(int8(v))
	case bool:
		if v {
			return int8(1), nil
		} else {
			return int8(0), nil
		}
	case float32:
		return cv2(float64(v))
	case float64:
		return cv2(v)
	case string:
		return cv3(v)
	case nil:
		return int8(1), nil
	}
	return nil, errorConvertToBoolFailed
}

func (svbt SystemVariableBoolType) IsTrue(v interface{}) bool {
	switch vv := v.(type) {
	case int:
		return vv == 1
	case uint:
		return vv == uint(1)
	case int8:
		return vv == int8(1)
	case uint8:
		return vv == uint8(1)
	case int16:
		return vv == int16(1)
	case uint16:
		return vv == uint16(1)
	case int32:
		return vv == int32(1)
	case uint32:
		return vv == uint32(1)
	case int64:
		return vv == int64(1)
	case uint64:
		return vv == uint64(1)
	case bool:
		return vv
	case string:
		return strings.ToLower(vv) == "on" || strings.ToLower(vv) == "true"
	default:
		return false
	}
}

func (svbt SystemVariableBoolType) Type() types.T {
	return types.T_bool
}

func (svbt SystemVariableBoolType) MysqlType() defines.MysqlType {
	return defines.MYSQL_TYPE_BOOL
}

func (svbt SystemVariableBoolType) Zero() interface{} {
	return int8(0)
}

func (svbt SystemVariableBoolType) ConvertFromString(value string) (interface{}, error) {
	if value == "on" {
		return int8(1), nil
	} else if value == "off" {
		return int8(0), nil
	}

	convertVal, err := strconv.ParseInt(value, 10, 8)
	if err != nil {
		return nil, getErrorConvertFromStringToBoolFailed(value)
	}
	if convertVal != 1 && convertVal != 0 {
		return nil, getErrorConvertFromStringToBoolFailed(value)
	}
	return int8(convertVal), nil
}

type SystemVariableIntType struct {
	minimum int64
	maximum int64
}

func intRange(minimum, maximum int64) SystemVariableIntType {
	return SystemVariableIntType{minimum: minimum, maximum: maximum}
}

func (svit SystemVariableIntType) String() string {
	return "INT"
}

func (svit SystemVariableIntType) Convert(value interface{}) (interface{}, error) {
	cv1 := func(x int64) (interface{}, error) {
		if x >= svit.minimum && x <= svit.maximum {
			return x, nil
		}
		return nil, errorConvertToIntFailed
	}
	cv2 := func(x float64) (interface{}, error) {
		xx := int64(x)
		rxx := float64(xx)
		if x == rxx {
			return cv1(xx)
		}
		return nil, errorConvertToIntFailed
	}

	cv3 := func(x string) (interface{}, error) {
		convertVal, err := strconv.ParseInt(x, 10, 64)
		if err != nil {
			return nil, errorConvertToIntFailed
		}
		return cv1(convertVal)
	}

	switch v := value.(type) {
	case int:
		return cv1(int64(v))
	case uint:
		return cv1(int64(v))
	case int8:
		return cv1(int64(v))
	case uint8:
		return cv1(int64(v))
	case int16:
		return cv1(int64(v))
	case uint16:
		return cv1(int64(v))
	case int32:
		return cv1(int64(v))
	case uint32:
		return cv1(int64(v))
	case int64:
		return cv1(v)
	case uint64:
		return cv1(int64(v))
	case float32:
		return cv2(float64(v))
	case float64:
		return cv2(v)
	case string:
		return cv3(v)
	}
	return nil, errorConvertToIntFailed
}

func (svit SystemVariableIntType) Type() types.T {
	return types.T_int64
}

func (svit SystemVariableIntType) MysqlType() defines.MysqlType {
	return defines.MYSQL_TYPE_LONGLONG
}

func (svit SystemVariableIntType) Zero() interface{} {
	return int64(0)
}

func (svit SystemVariableIntType) ConvertFromString(value string) (interface{}, error) {
	convertVal, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return nil, getErrorConvertFromStringToIntFailed(value)
	}
	return convertVal, nil
}

type SystemVariableUintType struct {
	minimum uint64
	maximum uint64
}

func (svut SystemVariableUintType) String() string {
	return "UINT"
}

func (svut SystemVariableUintType) Convert(value interface{}) (interface{}, error) {
	cv1 := func(x uint64) (interface{}, error) {
		if x >= svut.minimum && x <= svut.maximum {
			return x, nil
		}
		return nil, errorConvertToUintFailed
	}
	cv2 := func(x float64) (interface{}, error) {
		xx := uint64(x)
		rxx := float64(xx)
		if x == rxx {
			return cv1(xx)
		}
		return nil, errorConvertToUintFailed
	}

	switch v := value.(type) {
	case int:
		return cv1(uint64(v))
	case uint:
		return cv1(uint64(v))
	case int8:
		return cv1(uint64(v))
	case uint8:
		return cv1(uint64(v))
	case int16:
		return cv1(uint64(v))
	case uint16:
		return cv1(uint64(v))
	case int32:
		return cv1(uint64(v))
	case uint32:
		return cv1(uint64(v))
	case int64:
		return cv1(uint64(v))
	case uint64:
		return cv1(v)
	case float32:
		return cv2(float64(v))
	case float64:
		return cv2(v)
	}
	return nil, errorConvertToUintFailed
}

func (svut SystemVariableUintType) Type() types.T {
	return types.T_uint64
}

func (svut SystemVariableUintType) MysqlType() defines.MysqlType {
	return defines.MYSQL_TYPE_LONGLONG
}

func (svut SystemVariableUintType) Zero() interface{} {
	return uint64(0)
}

func (svut SystemVariableUintType) ConvertFromString(value string) (interface{}, error) {
	convertVal, err := strconv.ParseUint(value, 10, 64)
	if err != nil {
		return nil, getErrorConvertFromStringToUintFailed(value)
	}
	return convertVal, nil
}

type SystemVariableDoubleType struct {
	minimum float64
	maximum float64
}

func (svdt SystemVariableDoubleType) String() string {
	return "DOUBLE"
}

func (svdt SystemVariableDoubleType) Convert(value interface{}) (interface{}, error) {
	cv1 := func(x float64) (interface{}, error) {
		if x >= svdt.minimum && x <= svdt.maximum {
			return x, nil
		}
		return nil, errorConvertToUintFailed
	}

	switch v := value.(type) {
	case int:
		return cv1(float64(v))
	case uint:
		return cv1(float64(v))
	case int8:
		return cv1(float64(v))
	case uint8:
		return cv1(float64(v))
	case int16:
		return cv1(float64(v))
	case uint16:
		return cv1(float64(v))
	case int32:
		return cv1(float64(v))
	case uint32:
		return cv1(float64(v))
	case int64:
		return cv1(float64(v))
	case uint64:
		return cv1(float64(v))
	case float32:
		return cv1(float64(v))
	case float64:
		return cv1(v)
	case string:
		// some case '0.1' is recognized as string
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			return cv1(f)
		}
	}
	return nil, errorConvertToDoubleFailed
}

func (svdt SystemVariableDoubleType) Type() types.T {
	return types.T_float64
}

func (svdt SystemVariableDoubleType) MysqlType() defines.MysqlType {
	return defines.MYSQL_TYPE_DOUBLE
}

func (svdt SystemVariableDoubleType) Zero() interface{} {
	return float64(0)
}

func (svdt SystemVariableDoubleType) ConvertFromString(value string) (interface{}, error) {
	convertVal, err := strconv.ParseFloat(value, 64)
	if err != nil {
		return nil, getErrorConvertFromStringToDoubleFailed(value)
	}
	return convertVal, nil
}

var (
	// panic
	errorEnumHasMoreThan65535Values = moerr.NewInternalError(context.Background(), "the enum has more than 65535 values")
)

type SystemVariableEnumType struct {
	//tag name -> id
	tagName2Id map[string]int

	// id -> tag name
	id2TagName []string
}

func enumValues(values ...string) SystemVariableEnumType {
	if len(values) > 65535 {
		panic(errorEnumHasMoreThan65535Values)
	}
	tagName2Id := make(map[string]int)
	for i, value := range values {
		tagName2Id[strings.ToLower(value)] = i
	}
	return SystemVariableEnumType{
		tagName2Id: tagName2Id,
		id2TagName: values,
	}
}

func (svet SystemVariableEnumType) String() string {
	return "ENUM"
}

func (svet SystemVariableEnumType) Convert(value interface{}) (interface{}, error) {
	cv1 := func(x int) (interface{}, error) {
		if x >= 0 && x < len(svet.id2TagName) {
			return svet.id2TagName[x], nil
		}
		return nil, errorConvertToEnumFailed
	}
	cv2 := func(x float64) (interface{}, error) {
		xx := int(x)
		rxx := float64(xx)
		if x == rxx {
			return cv1(xx)
		}
		return nil, errorConvertToUintFailed
	}

	switch v := value.(type) {
	case int:
		return cv1(v)
	case uint:
		return cv1(int(v))
	case int8:
		return cv1(int(v))
	case uint8:
		return cv1(int(v))
	case int16:
		return cv1(int(v))
	case uint16:
		return cv1(int(v))
	case int32:
		return cv1(int(v))
	case uint32:
		return cv1(int(v))
	case int64:
		return cv1(int(v))
	case uint64:
		return cv1(int(v))
	case float32:
		return cv2(float64(v))
	case float64:
		return cv2(v)
	case string:
		if id, ok := svet.tagName2Id[strings.ToLower(v)]; ok {
			return svet.id2TagName[id], nil
		}
	}
	return nil, errorConvertToEnumFailed
}

func (svet SystemVariableEnumType) Type() types.T {
	return types.T_varchar
}

func (svet SystemVariableEnumType) MysqlType() defines.MysqlType {
	return defines.MYSQL_TYPE_VARCHAR
}

func (svet SystemVariableEnumType) Zero() interface{} {
	return ""
}

func (svet SystemVariableEnumType) ConvertFromString(value string) (interface{}, error) {
	lowerName := strings.ToLower(value)
	if val, ok := svet.tagName2Id[lowerName]; !ok {
		return nil, getErrorConvertFromStringToEnumFailed(value)
	} else {
		return svet.id2TagName[val], nil
	}
}

const (
	//reference : https://dev.mysql.com/doc/refman/8.0/en/storage-requirements.html#data-types-storage-reqs-strings
	MaxMemberCountOfSetType = 64
)

var (
	// panic error
	errorValuesOfSetIsEmpty       = moerr.NewInternalError(context.Background(), "the count of values for set is empty")
	errorValuesOfSetGreaterThan64 = moerr.NewInternalError(context.Background(), "the count of value is greater than 64")
	errorValueHasComma            = moerr.NewInternalError(context.Background(), "the value has the comma")
	errorValueIsDuplicate         = moerr.NewInternalError(context.Background(), "the value is duplicate")
	errorValuesAreNotEnough       = moerr.NewInternalError(context.Background(), "values are not enough") // convert
	errorValueIsInvalid           = moerr.NewInternalError(context.Background(), "the value is invalid")  // convert
)

type SystemVariableSetType struct {
	normalized2original map[string]string
	value2BitIndex      map[string]int
	bitIndex2Value      map[int]string
}

func (svst SystemVariableSetType) String() string {
	return fmt.Sprintf("SET('%v')",
		strings.Join(svst.Values(), "','"))
}

func (svst SystemVariableSetType) Values() []string {
	bitsCount := 64 - bits2.LeadingZeros64(svst.bitmap())
	var res []string
	for i := 0; i < bitsCount; i++ {
		res = append(res, svst.bitIndex2Value[i])
	}
	return res
}

func (svst SystemVariableSetType) bitmap() uint64 {
	cnt := uint64(len(svst.value2BitIndex))
	if cnt == 64 {
		return math.MaxUint64
	}
	return uint64(1<<cnt) - 1
}

func (svst SystemVariableSetType) bits2string(bits uint64) (string, error) {
	bld := strings.Builder{}
	bitCount := 64 - bits2.LeadingZeros64(bits)
	if bitCount > len(svst.bitIndex2Value) {
		return "", errorValuesAreNotEnough
	}

	for i := 0; i < bitCount; i++ {
		mask := uint64(1 << uint64(i))
		if mask&bits != 0 {
			v, ok := svst.bitIndex2Value[i]
			if !ok {
				return "", errorValueIsInvalid
			}
			if bld.Len() > 0 {
				bld.WriteByte(',')
			}
			bld.WriteString(v)
		}
	}

	bldString := bld.String()
	return bldString, nil
}

func (svst SystemVariableSetType) string2bits(s string) (uint64, error) {
	if len(s) == 0 {
		return 0, nil
	}
	ss := strings.Split(s, ",")
	bits := uint64(0)
	for _, sss := range ss {
		normalized := strings.ToLower(strings.TrimRight(sss, " "))
		if origin, ok := svst.normalized2original[normalized]; ok {
			bits |= 1 << svst.value2BitIndex[origin]
		} else {
			if x, err := strconv.ParseUint(sss, 10, 64); err == nil {
				if x == 0 {
					continue
				}
				bitsCount := bits2.TrailingZeros64(x)
				xv := 1 << uint64(bitsCount)
				if _, ok2 := svst.bitIndex2Value[xv]; ok2 {
					bits |= uint64(xv)
					continue
				}
			}
			return 0, errorValueIsInvalid
		}
	}
	return bits, nil
}

func (svst SystemVariableSetType) Convert(value interface{}) (interface{}, error) {
	if value == nil {
		return nil, nil
	}
	cv1 := func(x uint64) (interface{}, error) {
		if x <= svst.bitmap() {
			return svst.bits2string(x)
		}
		return nil, errorConvertToSetFailed
	}
	cv2 := func(x string) (interface{}, error) {
		bits, err := svst.string2bits(x)
		if err != nil {
			return nil, err
		}
		return svst.bits2string(bits)
	}

	switch v := value.(type) {
	case int:
		return cv1(uint64(v))
	case uint:
		return cv1(uint64(v))
	case int8:
		return cv1(uint64(v))
	case uint8:
		return cv1(uint64(v))
	case int16:
		return cv1(uint64(v))
	case uint16:
		return cv1(uint64(v))
	case int32:
		return cv1(uint64(v))
	case uint32:
		return cv1(uint64(v))
	case int64:
		return cv1(uint64(v))
	case uint64:
		return cv1(v)
	case float32:
		return cv1(uint64(v))
	case float64:
		return cv1(uint64(v))
	case string:
		return cv2(v)
	case []byte:
		return cv2(string(v))
	}
	return nil, errorConvertToSetFailed
}

func (svst SystemVariableSetType) Type() types.T {
	return types.T_any
}

func (svst SystemVariableSetType) MysqlType() defines.MysqlType {
	return defines.MYSQL_TYPE_SET
}

func (svst SystemVariableSetType) Zero() interface{} {
	return ""
}

func (svst SystemVariableSetType) ConvertFromString(value string) (interface{}, error) {
	bits, err := svst.string2bits(value)
	if err != nil {
		return nil, getErrorConvertFromStringToSetFailed(value)
	}
	return svst.bits2string(bits)
}

func setValues(values ...string) SystemVariableSetType {
	if len(values) == 0 {
		panic(errorValuesOfSetIsEmpty)
	}
	if len(values) > MaxMemberCountOfSetType {
		panic(errorValuesOfSetGreaterThan64)
	}

	normalized2original := make(map[string]string)
	value2BitIndex := make(map[string]int)
	bitIndex2Value := make(map[int]string)
	for i, value := range values {
		if strings.Contains(value, ",") {
			panic(errorValueHasComma)
		}
		v := strings.TrimRight(value, " ")
		lv := strings.ToLower(v)
		if _, ok := normalized2original[lv]; ok {
			panic(errorValueIsDuplicate)
		}
		normalized2original[lv] = v
		value2BitIndex[v] = i
		bitIndex2Value[i] = v
	}

	return SystemVariableSetType{
		normalized2original: normalized2original,
		value2BitIndex:      value2BitIndex,
		bitIndex2Value:      bitIndex2Value,
	}
}

type SystemVariableStringType struct{}

// SystemVariableLocaleType validates lc_time_names at SET time. Keep the
// canonical spelling returned by MySQL while accepting case-insensitive input.
type SystemVariableLocaleType struct{}

func (SystemVariableLocaleType) String() string { return "STRING" }

func (SystemVariableLocaleType) Convert(value interface{}) (interface{}, error) {
	if value == nil {
		return "en_US", nil
	}
	s, ok := value.(string)
	if !ok {
		return nil, errorConvertToStringFailed
	}
	return normalizeTimeLocale(s)
}

func (SystemVariableLocaleType) Type() types.T { return types.T_varchar }

func (SystemVariableLocaleType) MysqlType() defines.MysqlType { return defines.MYSQL_TYPE_VARCHAR }

func (SystemVariableLocaleType) Zero() interface{} { return "en_US" }

func (SystemVariableLocaleType) ConvertFromString(value string) (interface{}, error) {
	return normalizeTimeLocale(value)
}

func normalizeTimeLocale(value string) (string, error) {
	value = strings.TrimSpace(value)
	for _, locale := range function.TemporalLocaleNames() {
		if strings.EqualFold(value, locale) {
			return locale, nil
		}
	}
	return "", moerr.NewInvalidInputf(context.Background(), "Unknown locale: '%s'", value)
}

func (svst SystemVariableStringType) String() string {
	return "STRING"
}

func (svst SystemVariableStringType) Convert(value interface{}) (interface{}, error) {
	if value == nil {
		return "", nil
	}
	if v, ok := value.(string); ok {
		return v, nil
	}
	return nil, errorConvertToStringFailed
}

func (svst SystemVariableStringType) Type() types.T {
	return types.T_varchar
}

func (svst SystemVariableStringType) MysqlType() defines.MysqlType {
	return defines.MYSQL_TYPE_VARCHAR
}

func (svst SystemVariableStringType) Zero() interface{} {
	return ""
}

func (svst SystemVariableStringType) ConvertFromString(value string) (interface{}, error) {
	return value, nil
}

type SystemVariable struct {
	// scope of the system variable includes Global,Session,Both
	Scope Scope

	// can be changed during runtime
	Dynamic bool

	//can be set for single query by SET_VAR()
	SetVarHintApplies bool

	Type SystemVariableType

	Default interface{}

	UpdateSessVar func(context.Context, *Session, *SystemVariables, string, interface{}) error
}

func (sv SystemVariable) GetScope() Scope {
	return sv.Scope
}

func (sv SystemVariable) GetDynamic() bool {
	return sv.Dynamic
}

func (sv SystemVariable) GetSetVarHintApplies() bool {
	return sv.SetVarHintApplies
}

func (sv SystemVariable) GetType() SystemVariableType {
	return sv.Type
}

func (sv SystemVariable) GetDefault() interface{} {
	return sv.Default
}

type GlobalSysVarsMgr struct {
	sync.Mutex
	accountsGlobalSysVarsMap map[uint32]*SystemVariables
}

func useTomlConfigOverOtherConfigs(CNServiceConfig *config.FrontendParameters, sysVarsMp map[string]interface{}) {
	sysVarsMp["version_comment"] = CNServiceConfig.VersionComment

	verVal := serverVersion.Load().(string)
	verPrefix := CNServiceConfig.ServerVersionPrefix
	sysVarsMp["version"] = verPrefix + verVal
}

func resolveServerID(ses *Session) string {
	if ses == nil {
		return ""
	}
	rm := ses.getRoutineManager()
	if rm == nil || rm.baseService == nil {
		return ""
	}
	serviceID := rm.baseService.ID()
	return serviceID
}

// Get return sys vars of accountId
func (m *GlobalSysVarsMgr) Get(accountId uint32, ses *Session, ctx context.Context, bh BackgroundExec) (*SystemVariables, error) {
	m.Lock()
	sysVars, ok := m.accountsGlobalSysVarsMap[accountId]
	var mutationGeneration uint64
	if ok {
		mutationGeneration = sysVars.getMutationGeneration()
	}
	m.Unlock()

	sysVarsMp, err := ses.getGlobalSysVars(ctx, bh)
	if err != nil {
		return nil, err
	}

	CNServiceConfig := getPu(ses.service).SV
	useTomlConfigOverOtherConfigs(CNServiceConfig, sysVarsMp)
	sysVarsMp["server_id"] = resolveServerID(ses)

	m.Lock()
	defer m.Unlock()
	current, exists := m.accountsGlobalSysVarsMap[accountId]
	if !exists {
		current = &SystemVariables{mp: sysVarsMp}
		m.accountsGlobalSysVarsMap[accountId] = current
		return current, nil
	}
	// The account entry was created or replaced while the catalog read was in
	// flight. Keep the currently published object instead of updating a stale,
	// detached one.
	if !ok || current != sysVars {
		return current, nil
	}
	current.replaceIfMutationGeneration(mutationGeneration, sysVarsMp)
	return current, nil
}

func (m *GlobalSysVarsMgr) Put(accountId uint32, vars *SystemVariables) {
	m.Lock()
	defer m.Unlock()
	m.accountsGlobalSysVarsMap[accountId] = vars
}

var GSysVarsMgr = &GlobalSysVarsMgr{
	accountsGlobalSysVarsMap: make(map[uint32]*SystemVariables),
}

// SystemVariables is account level
type SystemVariables struct {
	mu sync.Mutex
	// name -> value/default
	mp map[string]interface{}
	// mutationGeneration advances only on successful local mutations. A
	// refresh is derived from the catalog and must not invalidate another
	// refresh that observed the same local generation.
	mutationGeneration uint64
}

const (
	transactionIsolationSystemVariable      = "transaction_isolation"
	transactionIsolationSystemVariableAlias = "tx_isolation"
	transactionReadOnlySystemVariable       = "transaction_read_only"
	transactionReadOnlySystemVariableAlias  = "tx_read_only"
)

func canonicalSystemVariableName(name string) string {
	name = strings.ToLower(name)
	switch name {
	case transactionIsolationSystemVariableAlias:
		return transactionIsolationSystemVariable
	case transactionReadOnlySystemVariableAlias:
		return transactionReadOnlySystemVariable
	case "innodb_lock_wait_timeout":
		return "lock_wait_timeout"
	}
	return name
}

func isTransactionIsolationSystemVariable(name string) bool {
	return canonicalSystemVariableName(name) == transactionIsolationSystemVariable
}

func isTransactionReadOnlySystemVariable(name string) bool {
	return canonicalSystemVariableName(name) == transactionReadOnlySystemVariable
}

func transactionSystemVariableAlias(name string) string {
	switch canonicalName := canonicalSystemVariableName(name); canonicalName {
	case transactionIsolationSystemVariable:
		return transactionIsolationSystemVariableAlias
	case transactionReadOnlySystemVariable:
		return transactionReadOnlySystemVariableAlias
	default:
		return ""
	}
}

func (sv *SystemVariables) getMutationGeneration() uint64 {
	sv.mu.Lock()
	defer sv.mu.Unlock()
	return sv.mutationGeneration
}

// replaceIfMutationGeneration publishes a refreshed snapshot only when no
// local mutation has been applied since the refresh started.
func (sv *SystemVariables) replaceIfMutationGeneration(generation uint64, mp map[string]interface{}) {
	sv.mu.Lock()
	defer sv.mu.Unlock()
	if sv.mutationGeneration != generation {
		return
	}
	sv.mp = mp
}

// Clone returns a copy of sv
func (sv *SystemVariables) Clone() *SystemVariables {
	sv.mu.Lock()
	defer sv.mu.Unlock()
	mp := make(map[string]interface{}, len(sv.mp))
	for name, value := range sv.mp {
		mp[name] = value
	}
	return &SystemVariables{mp: mp}
}

func (sv *SystemVariables) Get(name string) interface{} {
	sv.mu.Lock()
	defer sv.mu.Unlock()
	name = canonicalSystemVariableName(name)
	value, ok := sv.mp[name]
	if !ok {
		// Accept an in-memory snapshot produced by an older node that only
		// populated a legacy transaction-variable alias. Catalog loading
		// normalizes this state, but the fallback keeps rolling upgrades and
		// tests deterministic.
		if alias := transactionSystemVariableAlias(name); alias != "" {
			value = sv.mp[alias]
		}
	}
	return value
}

func (sv *SystemVariables) Set(name string, value interface{}) {
	sv.mu.Lock()
	defer sv.mu.Unlock()
	name = canonicalSystemVariableName(name)
	sv.mp[name] = value
	if alias := transactionSystemVariableAlias(name); alias != "" {
		// Keep SHOW-style map iteration and any legacy direct lookup coherent
		// while all semantic reads resolve through the canonical name.
		sv.mp[alias] = value
	}
	sv.mutationGeneration++
}

// definitions of system variables
const (
	enableExplainScheduling = "enable_explain_scheduling"
	maxPreparedStmtCount    = "max_prepared_stmt_count"
	queryMaxWorkers         = "query_max_workers"
	queryPoolStrict         = "query_pool_strict"
)

func readOnlyVariable(scope Scope, typ SystemVariableType, value any) SystemVariable {
	return SystemVariable{Scope: scope, Type: typ, Default: value}
}

func dynamicVariable(scope Scope, typ SystemVariableType, value any) SystemVariable {
	return SystemVariable{Scope: scope, Dynamic: true, Type: typ, Default: value}
}

func hintVariable(scope Scope, typ SystemVariableType, value any) SystemVariable {
	return SystemVariable{Scope: scope, Dynamic: true, SetVarHintApplies: true, Type: typ, Default: value}
}

var gSysVarsDefs = systemVariableDefinitions()

// mysqlCompileTarget uses MySQL spellings for the binary's build target.
// Keep the Go target names when there is no known equivalent.
func mysqlCompileTarget(goos, goarch string) (machine, system string) {
	machine, system = goarch, goos
	if goarch == "amd64" {
		machine = "x86_64"
	}
	switch goos {
	case "linux":
		system = "Linux"
		if goarch == "arm64" {
			machine = "aarch64"
		}
	case "darwin":
		system = "Darwin"
	}
	return machine, system
}

func systemVariableDefinitions() map[string]SystemVariable {
	machine, system := mysqlCompileTarget(runtime.GOOS, runtime.GOARCH)
	// Both SQL names share a domain and default. canonicalSystemVariableName
	// resolves them to the same stored value.
	lockWait := hintVariable(ScopeBoth, intRange(1, 31536000), defaultLockWaitTimeoutSeconds)
	return map[string]SystemVariable{
		"port":               readOnlyVariable(ScopeGlobal, intRange(0, 65535), int64(6001)),
		"host":               readOnlyVariable(ScopeGlobal, SystemVariableStringType{}, "0.0.0.0"),
		"max_allowed_packet": dynamicVariable(ScopeBoth, intRange(1024, 1073741824), int64(67108864)),
		"version_comment":    readOnlyVariable(ScopeGlobal, SystemVariableStringType{}, "MatrixOne"),
		"server_id":          readOnlyVariable(ScopeGlobal, SystemVariableStringType{}, ""),
		"tx_isolation": dynamicVariable(ScopeBoth,
			enumValues("READ-UNCOMMITTED", "READ-COMMITTED", "REPEATABLE-READ", "SERIALIZABLE"),
			"REPEATABLE-READ",
		),
		"testglobalvar_dyn":        dynamicVariable(ScopeGlobal, intRange(0, 100), int64(0)),
		"testglobalvar_nodyn":      readOnlyVariable(ScopeGlobal, intRange(0, 100), int64(0)),
		"testsessionvar_dyn":       dynamicVariable(ScopeSession, intRange(0, 100), int64(0)),
		"testsessionvar_nodyn":     readOnlyVariable(ScopeSession, intRange(0, 100), int64(0)),
		ProtectedDatabases:         dynamicVariable(ScopeGlobal, SystemVariableStringType{}, ""),
		"testbothvar_dyn":          dynamicVariable(ScopeBoth, intRange(0, 100), int64(0)),
		"testbotchvar_nodyn":       readOnlyVariable(ScopeBoth, intRange(0, 100), int64(0)),
		"character_set_client":     dynamicVariable(ScopeBoth, SystemVariableStringType{}, "utf8mb4"),
		"character_set_server":     dynamicVariable(ScopeBoth, SystemVariableStringType{}, "utf8mb4"),
		"character_set_database":   dynamicVariable(ScopeBoth, SystemVariableStringType{}, "utf8mb4"),
		"character_set_connection": dynamicVariable(ScopeBoth, SystemVariableStringType{}, "utf8mb4"),
		"character_set_results":    dynamicVariable(ScopeBoth, SystemVariableStringType{}, "utf8mb4"),

		"cl_runtime": dynamicVariable(ScopeBoth, SystemVariableStringType{}, "C"),

		"collation_connection": dynamicVariable(ScopeBoth, SystemVariableStringType{}, "default"),
		// This is also the fallback inherited by an unqualified CREATE TABLE.
		"collation_server": dynamicVariable(ScopeGlobal, SystemVariableStringType{}, "utf8mb4_general_ci"),
		"license":          dynamicVariable(ScopeGlobal, SystemVariableStringType{}, "APACHE"),
		"autocommit":       dynamicVariable(ScopeBoth, SystemVariableBoolType{}, int64(1)),
		// A new value is appended, never inserted: SET bit indexes are
		// positional, so inserting mid-list would change the bit of every value
		// after it. A token the planner reads at bind time must also be wired
		// into updateSqlModeCaches and PrepareStmt, as ONLY_FULL_GROUP_BY is.
		"sql_mode": hintVariable(ScopeBoth,
			setValues(
				"ANSI",
				"TRADITIONAL",
				"ALLOW_INVALID_DATES",
				"ANSI_QUOTES",
				"ERROR_FOR_DIVISION_BY_ZERO",
				"HIGH_NOT_PRECEDENCE",
				"IGNORE_SPACE",
				"MATRIXONE_NATIVE",
				"NO_AUTO_VALUE_ON_ZERO",
				"NO_BACKSLASH_ESCAPES",
				"NO_DIR_IN_CREATE",
				"NO_ENGINE_SUBSTITUTION",
				"NO_UNSIGNED_SUBTRACTION",
				"NO_ZERO_DATE",
				"NO_ZERO_IN_DATE",
				"ONLY_FULL_GROUP_BY",
				"PAD_CHAR_TO_FULL_LENGTH",
				"PIPES_AS_CONCAT",
				"REAL_AS_FLOAT",
				"STRICT_ALL_TABLES",
				"STRICT_TRANS_TABLES",
				"TIME_TRUNCATE_FRACTIONAL",
				"ENABLE_BOOL_SUMAVG",
			),
			"ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION,NO_ZERO_DATE,NO_ZERO_IN_DATE,ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,ENABLE_BOOL_SUMAVG",
		),
		"completion_type": dynamicVariable(ScopeBoth, enumValues("NO_CHAIN", "CHAIN", "RELEASE"), "NO_CHAIN"),
		"time_zone": {
			Scope: ScopeBoth, Dynamic: true, SetVarHintApplies: true,
			Type: SystemVariableStringType{}, Default: "SYSTEM",
			UpdateSessVar: updateTimeZone,
		},
		"auto_increment_increment": hintVariable(ScopeBoth, intRange(1, 65535), int64(1)),
		"auto_increment_offset":    hintVariable(ScopeBoth, intRange(1, 65535), int64(1)),
		"init_connect":             dynamicVariable(ScopeGlobal, SystemVariableStringType{}, ""),
		"interactive_timeout":      hintVariable(ScopeBoth, intRange(1, 31536000), int64(86400)),
		"lower_case_table_names":   dynamicVariable(ScopeGlobal, intRange(0, 2), int64(1)),
		"net_write_timeout":        dynamicVariable(ScopeBoth, intRange(1, 31536000), int64(60)),
		"system_time_zone":         readOnlyVariable(ScopeGlobal, SystemVariableStringType{}, getSystemTimeZone()),
		"transaction_isolation": dynamicVariable(ScopeBoth,
			enumValues("READ-UNCOMMITTED", "READ-COMMITTED", "REPEATABLE-READ", "SERIALIZABLE"),
			"REPEATABLE-READ",
		),
		"wait_timeout":             dynamicVariable(ScopeBoth, intRange(1, 31536000), int64(86400)),
		warningCountSystemVariable: readOnlyVariable(ScopeSession, SystemVariableUintType{minimum: 0, maximum: math.MaxUint64}, uint64(0)),
		errorCountSystemVariable:   readOnlyVariable(ScopeSession, SystemVariableUintType{minimum: 0, maximum: math.MaxUint64}, uint64(0)),
		"sql_safe_updates":         dynamicVariable(ScopeBoth, intRange(0, 1), int64(0)),
		"profiling":                dynamicVariable(ScopeBoth, intRange(0, 1), int64(0)),
		"performance_schema":       dynamicVariable(ScopeBoth, intRange(0, 1), int64(0)),
		"transaction_read_only":    dynamicVariable(ScopeBoth, intRange(0, 1), int64(0)),
		"tx_read_only":             dynamicVariable(ScopeBoth, intRange(0, 1), int64(0)),
		"sql_select_limit": dynamicVariable(ScopeBoth,
			SystemVariableUintType{minimum: 0, maximum: 18446744073709551615},
			uint64(18446744073709551615),
		),
		"save_query_result":    dynamicVariable(ScopeBoth, SystemVariableBoolType{}, int64(0)),
		"query_result_timeout": dynamicVariable(ScopeBoth, SystemVariableUintType{minimum: 0, maximum: 18446744073709551615}, uint64(24)),
		"query_result_maxsize": dynamicVariable(ScopeBoth, SystemVariableUintType{minimum: 0, maximum: 18446744073709551615}, uint64(100)),
		// MySQL rolls back only the failing statement when a statement errors,
		// leaving the transaction open, and that is MO's default. Turning this on
		// makes any error roll back the whole transaction instead, for
		// applications that treat a failed statement as fatal to the unit of work.
		//
		// Only errors do this. A warning (a truncated value, say) is reported
		// through the same error type but never discards a transaction.
		"mo_rollback_txn_on_error": dynamicVariable(ScopeBoth, SystemVariableBoolType{}, int8(0)),
		// CN primary-key validation for ordinary LOAD only. INSERT keeps its
		// existing checks; TN validation is controlled independently below.
		"mo_pk_check_by_cn": dynamicVariable(ScopeSession, SystemVariableBoolType{}, int8(0)),
		//whether TN does primary key uniqueness check against transaction's workspace or not.
		"mo_pk_check_by_dn":                            dynamicVariable(ScopeSession, SystemVariableBoolType{}, int8(0)),
		"enable_instant_add_column":                    dynamicVariable(ScopeGlobal, SystemVariableBoolType{}, int8(0)),
		"net_buffer_length":                            dynamicVariable(ScopeBoth, intRange(1024, 1048576), int64(16384)),
		"enable_privilege_cache":                       dynamicVariable(ScopeBoth, SystemVariableBoolType{}, int64(1)),
		"clear_privilege_cache":                        dynamicVariable(ScopeSession, SystemVariableBoolType{}, int64(0)),
		"foreign_key_checks":                           dynamicVariable(ScopeBoth, SystemVariableBoolType{}, int64(1)),
		"authentication_policy":                        dynamicVariable(ScopeGlobal, SystemVariableStringType{}, "*"),
		"authentication_windows_log_level":             readOnlyVariable(ScopeGlobal, intRange(0, 4), int64(2)),
		"authentication_windows_use_principal_name":    readOnlyVariable(ScopeGlobal, SystemVariableBoolType{}, int64(1)),
		"automatic_sp_privileges":                      dynamicVariable(ScopeGlobal, SystemVariableBoolType{}, int64(1)),
		"auto_generate_certs":                          readOnlyVariable(ScopeGlobal, SystemVariableBoolType{}, int64(1)),
		"avoid_temporal_upgrade":                       dynamicVariable(ScopeGlobal, SystemVariableBoolType{}, int64(0)),
		"back_log":                                     readOnlyVariable(ScopeGlobal, intRange(1, 65535), int64(1)),
		"basedir":                                      readOnlyVariable(ScopeGlobal, SystemVariableStringType{}, ""),
		"big_tables":                                   dynamicVariable(ScopeBoth, SystemVariableBoolType{}, int64(0)),
		"bind_address":                                 readOnlyVariable(ScopeGlobal, SystemVariableStringType{}, "*"),
		"block_encryption_mode":                        dynamicVariable(ScopeBoth, SystemVariableStringType{}, "aes-128-ecb"),
		"build_id":                                     readOnlyVariable(ScopeGlobal, SystemVariableStringType{}, ""),
		"bulk_insert_buffer_size":                      hintVariable(ScopeBoth, intRange(0, 4294967295), int64(8388608)),
		"caching_sha2_password_digest_rounds":          readOnlyVariable(ScopeGlobal, intRange(5000, 4095000), int64(5000)),
		"caching_sha2_password_auto_generate_rsa_keys": readOnlyVariable(ScopeGlobal, SystemVariableBoolType{}, int64(1)),
		"caching_sha2_password_private_key_path":       readOnlyVariable(ScopeGlobal, SystemVariableStringType{}, "private_key.pem"),
		"character_set_filesystem":                     dynamicVariable(ScopeBoth, SystemVariableStringType{}, "binary"),
		"character_set_system":                         readOnlyVariable(ScopeGlobal, SystemVariableStringType{}, "utf8mb3"),
		"character_sets_dir":                           readOnlyVariable(ScopeGlobal, SystemVariableStringType{}, ""),
		"check_proxy_users":                            dynamicVariable(ScopeGlobal, SystemVariableBoolType{}, int64(0)),
		"collation_database":                           dynamicVariable(ScopeBoth, SystemVariableStringType{}, "utf8mb4_0900_ai_ci"),
		"concurrent_insert":                            dynamicVariable(ScopeGlobal, enumValues("NEVER", "AUTO", "ALWAYS", "0", "1", "2"), "AUTO"),
		"connect_timeout":                              dynamicVariable(ScopeGlobal, intRange(2, 31536000), int64(10)),
		"connection_memory_chunk_size":                 dynamicVariable(ScopeBoth, intRange(0, 536870912), int64(8192)),
		"connection_memory_limit":                      dynamicVariable(ScopeBoth, intRange(0, math.MaxInt64), int64(math.MaxInt64)),
		"core_file":                                    readOnlyVariable(ScopeGlobal, SystemVariableBoolType{}, int64(0)),
		"create_admin_listener_thread":                 readOnlyVariable(ScopeGlobal, SystemVariableBoolType{}, int64(0)),
		"cte_max_recursion_depth":                      dynamicVariable(ScopeBoth, intRange(0, 4294967295), int64(1000)),
		// cte_max_memory_bytes is an approximate per-query, per-CN OOM circuit
		// breaker for batches retained by recursive CTEs, not byte-exact billing
		// for all operators in the statement. Zero disables the circuit breaker.
		"cte_max_memory_bytes": dynamicVariable(ScopeBoth, intRange(0, 1099511627776), int64(1073741824)),
		"datadir":              readOnlyVariable(ScopeGlobal, SystemVariableStringType{}, ""),
		"debug":                dynamicVariable(ScopeBoth, SystemVariableStringType{}, "/tmp/mysqld.trace"),
		"debug_sync":           dynamicVariable(ScopeSession, SystemVariableStringType{}, ""),
		"debug_break":          dynamicVariable(ScopeSession, SystemVariableBoolType{}, int64(0)),

		"default_authentication_plugin": readOnlyVariable(ScopeGlobal,
			enumValues("mysql_native_password", "sha256_password", "caching_sha2_password"),
			"caching_sha2_password",
		),
		"default_collation_for_utf8mb4": dynamicVariable(ScopeBoth, enumValues("utf8mb4_0900_ai_ci", "utf8mb4_general_ci"), "utf8mb4_0900_ai_ci"),
		"default_storage_engine":        dynamicVariable(ScopeBoth, enumValues("InnoDB"), "InnoDB"),
		"view_security_type":            dynamicVariable(ScopeSession, enumValues("DEFINER", "INVOKER"), "DEFINER"),
		"default_table_encryption":      hintVariable(ScopeBoth, SystemVariableBoolType{}, int64(0)),
		"default_tmp_storage_engine":    hintVariable(ScopeBoth, enumValues("InnoDB"), "InnoDB"),
		"default_week_format":           dynamicVariable(ScopeBoth, intRange(0, 7), int64(0)),
		"delay_key_write":               dynamicVariable(ScopeGlobal, enumValues("OFF", "ON", "ALL"), "ON"),
		"delayed_insert_limit":          dynamicVariable(ScopeGlobal, intRange(1, math.MaxInt64), int64(100)),
		"delayed_insert_timeout":        dynamicVariable(ScopeGlobal, intRange(1, 31536000), int64(300)),
		"delayed_queue_size":            dynamicVariable(ScopeGlobal, intRange(1, math.MaxInt64), int64(1000)),
		// Store CHAR(N) / VARCHAR(N), N <= 4, columns declared by DDL as the
		// fixed-width RuneX types. Columns already stored keep their type.
		plan2.MapShortCharTypeVariable:      dynamicVariable(ScopeBoth, SystemVariableBoolType{}, int64(1)),
		"delete_opt_to_truncate":            dynamicVariable(ScopeSession, SystemVariableBoolType{}, int64(1)),
		"disabled_storage_engines":          readOnlyVariable(ScopeGlobal, SystemVariableStringType{}, ""),
		"disconnect_on_expired_password":    readOnlyVariable(ScopeGlobal, SystemVariableBoolType{}, int64(1)),
		"div_precision_increment":           hintVariable(ScopeBoth, intRange(0, 30), int64(4)),
		"end_markers_in_json":               hintVariable(ScopeBoth, SystemVariableBoolType{}, int64(0)),
		"eq_range_index_dive_limit":         hintVariable(ScopeBoth, intRange(0, 4294967295), int64(0)),
		"event_scheduler":                   dynamicVariable(ScopeGlobal, enumValues("ON", "OFF", "DISABLED"), "DISABLED"),
		"explain_format":                    dynamicVariable(ScopeBoth, enumValues("DEFAULT", "TRADITIONAL", "JSON", "TREE"), "TRADITIONAL"),
		"explicit_defaults_for_timestamp":   dynamicVariable(ScopeBoth, SystemVariableBoolType{}, int64(1)),
		"timestamp":                         dynamicVariable(ScopeSession, SystemVariableDoubleType{minimum: 0, maximum: float64(math.MaxInt64) / 1e9}, float64(0)),
		"external_user":                     readOnlyVariable(ScopeSession, SystemVariableStringType{}, ""),
		"flush":                             dynamicVariable(ScopeGlobal, SystemVariableBoolType{}, int64(0)),
		"flush_time":                        dynamicVariable(ScopeGlobal, intRange(0, 31536000), int64(0)),
		"ft_boolean_syntax":                 dynamicVariable(ScopeGlobal, SystemVariableStringType{}, "+ -><()~*:\"\"&|"),
		"ft_max_word_len":                   readOnlyVariable(ScopeGlobal, intRange(10, 84), int64(84)),
		"ft_min_word_len":                   readOnlyVariable(ScopeGlobal, intRange(1, 82), int64(4)),
		"ft_query_expansion_limit":          readOnlyVariable(ScopeGlobal, intRange(0, 1000), int64(20)),
		"ft_stopword_file":                  readOnlyVariable(ScopeGlobal, SystemVariableStringType{}, ""),
		"general_log":                       dynamicVariable(ScopeGlobal, SystemVariableBoolType{}, int64(0)),
		"general_log_file":                  dynamicVariable(ScopeGlobal, SystemVariableStringType{}, "host_name.log"),
		"generated_random_password_length":  dynamicVariable(ScopeBoth, intRange(5, 255), int64(20)),
		"global_connection_memory_limit":    dynamicVariable(ScopeGlobal, intRange(16777216, math.MaxInt64), int64(math.MaxInt64)),
		"global_connection_memory_tracking": dynamicVariable(ScopeBoth, SystemVariableBoolType{}, int64(0)),
		groupConcatMaxLenVariable: hintVariable(ScopeBoth,
			SystemVariableUintType{minimum: groupConcatMaxLenMinimum, maximum: math.MaxUint64},
			uint64(1024),
		),
		"have_ssl":                          readOnlyVariable(ScopeGlobal, SystemVariableStringType{}, "YES"),
		"have_statement_timeout":            readOnlyVariable(ScopeGlobal, SystemVariableBoolType{}, int64(0)),
		"histogram_generation_max_mem_size": dynamicVariable(ScopeBoth, intRange(1000000, math.MaxInt64), int64(1000000)),
		"host_cache_size":                   dynamicVariable(ScopeGlobal, intRange(0, 65536), int64(0)),
		"hostname":                          readOnlyVariable(ScopeGlobal, SystemVariableStringType{}, ""),
		// MySQL 8.0 declares this variable in both global and session
		// scopes, and tools like mysqldump issue
		// `SET SESSION information_schema_stats_expiry=0`.
		// Rejecting the session-scope assignment breaks mysqldump.
		"information_schema_stats_expiry":  dynamicVariable(ScopeBoth, intRange(0, 86400), int64(86400)),
		"init_file":                        readOnlyVariable(ScopeGlobal, SystemVariableStringType{}, ""),
		"internal_tmp_disk_storage_engine": dynamicVariable(ScopeGlobal, enumValues("MYISAM", "INNODB"), "INNODB"),
		"internal_tmp_mem_storage_engine":  hintVariable(ScopeBoth, enumValues("MEMORY", "TempTable"), "TempTable"),
		"join_buffer_size":                 hintVariable(ScopeBoth, intRange(128, 4294967168), int64(262144)),
		"keep_files_on_create":             dynamicVariable(ScopeBoth, SystemVariableBoolType{}, int64(0)),
		"key_buffer_size":                  dynamicVariable(ScopeGlobal, intRange(0, 4294967295), int64(8388608)),
		"key_cache_age_threshold":          dynamicVariable(ScopeGlobal, intRange(100, 4294967295), int64(300)),
		"key_cache_block_size":             dynamicVariable(ScopeGlobal, intRange(512, 16384), int64(1024)),
		"key_cache_division_limit":         dynamicVariable(ScopeGlobal, intRange(1, 100), int64(100)),
		"large_files_support":              readOnlyVariable(ScopeGlobal, SystemVariableBoolType{}, int64(0)),
		"large_pages":                      readOnlyVariable(ScopeGlobal, SystemVariableBoolType{}, int64(0)),
		"large_page_size":                  readOnlyVariable(ScopeGlobal, intRange(0, 65535), int64(0)),
		"lc_messages":                      dynamicVariable(ScopeBoth, SystemVariableStringType{}, "en_US"),
		"lc_messages_dir":                  readOnlyVariable(ScopeGlobal, SystemVariableStringType{}, ""),
		"lc_time_names":                    dynamicVariable(ScopeBoth, SystemVariableLocaleType{}, "en_US"),
		"local_infile":                     dynamicVariable(ScopeGlobal, SystemVariableBoolType{}, int64(0)),
		// Keep the default bounded so a single abandoned or slow transaction
		// cannot stall every waiter behind the same row lock for hours.
		"lock_wait_timeout":                        lockWait,
		"innodb_lock_wait_timeout":                 lockWait,
		"locked_in_memory":                         readOnlyVariable(ScopeGlobal, SystemVariableBoolType{}, int64(0)),
		"log_error":                                readOnlyVariable(ScopeGlobal, SystemVariableStringType{}, ""),
		"log_error_services":                       dynamicVariable(ScopeGlobal, SystemVariableStringType{}, "log_filter_internal"),
		"log_error_suppression_list":               dynamicVariable(ScopeGlobal, SystemVariableStringType{}, ""),
		"log_error_verbosity":                      dynamicVariable(ScopeGlobal, intRange(1, 3), int64(2)),
		"log_output":                               dynamicVariable(ScopeGlobal, enumValues("TABLE", "FILE", "NONE"), "FILE"),
		"log_queries_not_using_indexes":            dynamicVariable(ScopeGlobal, SystemVariableBoolType{}, int64(0)),
		"log_raw":                                  dynamicVariable(ScopeGlobal, SystemVariableBoolType{}, int64(0)),
		"log_slow_admin_statements":                dynamicVariable(ScopeGlobal, SystemVariableBoolType{}, int64(0)),
		"log_slow_extra":                           dynamicVariable(ScopeGlobal, SystemVariableBoolType{}, int64(0)),
		"log_syslog":                               dynamicVariable(ScopeGlobal, SystemVariableBoolType{}, int64(1)),
		"log_syslog_facility":                      dynamicVariable(ScopeGlobal, SystemVariableStringType{}, "daemon"),
		"log_syslog_include_pid":                   dynamicVariable(ScopeGlobal, SystemVariableBoolType{}, int64(1)),
		"log_syslog_tag":                           dynamicVariable(ScopeGlobal, SystemVariableStringType{}, ""),
		"log_timestamps":                           dynamicVariable(ScopeGlobal, enumValues("UTC", "SYSTEM"), "UTC"),
		"log_throttle_queries_not_using_indexes":   dynamicVariable(ScopeGlobal, intRange(0, 4294967295), int64(0)),
		"long_query_time":                          dynamicVariable(ScopeBoth, SystemVariableDoubleType{minimum: 0, maximum: 31536000}, float64(10)),
		"low_priority_updates":                     dynamicVariable(ScopeBoth, SystemVariableBoolType{}, int64(0)),
		"lower_case_file_system":                   readOnlyVariable(ScopeGlobal, SystemVariableBoolType{}, int64(0)),
		"mandatory_roles":                          dynamicVariable(ScopeGlobal, SystemVariableStringType{}, ""),
		"max_connect_errors":                       dynamicVariable(ScopeGlobal, intRange(1, 4294967295), int64(100)),
		"max_connections":                          dynamicVariable(ScopeGlobal, intRange(1, 100000), int64(151)),
		"max_delayed_threads":                      dynamicVariable(ScopeBoth, intRange(0, 16384), int64(20)),
		"max_digest_length":                        readOnlyVariable(ScopeGlobal, intRange(0, 1048576), int64(1024)),
		"max_error_count":                          hintVariable(ScopeBoth, intRange(0, 65535), int64(1024)),
		"max_execution_time":                       hintVariable(ScopeBoth, intRange(0, 4294967295), int64(0)),
		"max_heap_table_size":                      hintVariable(ScopeBoth, intRange(16384, 4294966272), int64(16777216)),
		"max_insert_delayed_threads":               dynamicVariable(ScopeBoth, intRange(0, 16384), int64(20)),
		"max_join_size":                            hintVariable(ScopeBoth, intRange(0, math.MaxInt64), int64(math.MaxInt64)),
		"max_length_for_sort_data":                 hintVariable(ScopeBoth, intRange(4, 8388608), int64(4096)),
		"max_points_in_geometry":                   hintVariable(ScopeBoth, intRange(3, 1048576), int64(65536)),
		maxPreparedStmtCount:                       dynamicVariable(ScopeGlobal, intRange(0, 4194304), int64(16382)),
		"max_seeks_for_key":                        hintVariable(ScopeBoth, intRange(1, 4294967295), int64(4294967295)),
		"max_sort_length":                          hintVariable(ScopeBoth, intRange(4, 8388608), int64(1024)),
		"max_sp_recursion_depth":                   dynamicVariable(ScopeBoth, intRange(0, 255), int64(0)),
		"max_user_connections":                     dynamicVariable(ScopeBoth, intRange(0, 4294967295), int64(0)),
		"max_write_lock_count":                     dynamicVariable(ScopeGlobal, intRange(1, 4294967295), int64(4294967295)),
		"mecab_rc_file":                            readOnlyVariable(ScopeGlobal, SystemVariableStringType{}, ""),
		"metadata_locks_cache_size":                readOnlyVariable(ScopeGlobal, intRange(1, 1048576), int64(1024)),
		"metadata_locks_hash_instances":            readOnlyVariable(ScopeGlobal, intRange(1, 1024), int64(8)),
		"min_examined_row_limit":                   dynamicVariable(ScopeBoth, intRange(0, 4294967295), int64(0)),
		"moplugin_allowed_hosts":                   dynamicVariable(ScopeGlobal, SystemVariableStringType{}, "localhost"),
		"myisam_data_pointer_size":                 dynamicVariable(ScopeGlobal, intRange(2, 7), int64(6)),
		"myisam_max_sort_file_size":                dynamicVariable(ScopeGlobal, intRange(0, 2146435072), int64(2146435072)),
		"myisam_mmap_size":                         readOnlyVariable(ScopeGlobal, intRange(7, 4294967295), int64(4294967295)),
		"myisam_recover_options":                   readOnlyVariable(ScopeGlobal, enumValues("OFF", "DEFAULT", "BACKUP", "FORCE", "QUICK"), "OFF"),
		"myisam_repair_threads":                    dynamicVariable(ScopeBoth, intRange(1, 4294967295), int64(1)),
		"myisam_sort_buffer_size":                  dynamicVariable(ScopeBoth, intRange(4096, 4294967295), int64(8388608)),
		"myisam_stats_method":                      dynamicVariable(ScopeBoth, enumValues("nulls_unequal", "nulls_equal", "nulls_ignored"), "nulls_unequal"),
		"myisam_use_mmap":                          dynamicVariable(ScopeGlobal, SystemVariableBoolType{}, int64(0)),
		"mysql_native_password_proxy_users":        dynamicVariable(ScopeGlobal, SystemVariableBoolType{}, int64(0)),
		"named_pipe":                               readOnlyVariable(ScopeGlobal, SystemVariableBoolType{}, int64(0)),
		"named_pipe_full_access_group":             readOnlyVariable(ScopeGlobal, SystemVariableStringType{}, ""),
		"net_read_timeout":                         dynamicVariable(ScopeBoth, intRange(1, 31536000), int64(30)),
		"net_retry_count":                          dynamicVariable(ScopeBoth, intRange(1, 4294967295), int64(10)),
		"new":                                      dynamicVariable(ScopeBoth, SystemVariableBoolType{}, int64(0)),
		"ngram_token_size":                         readOnlyVariable(ScopeGlobal, intRange(1, 10), int64(3)),
		"offline_mode":                             dynamicVariable(ScopeGlobal, SystemVariableBoolType{}, int64(0)),
		"old":                                      dynamicVariable(ScopeGlobal, SystemVariableBoolType{}, int64(0)),
		"old_alter_table":                          dynamicVariable(ScopeBoth, SystemVariableBoolType{}, int64(0)),
		"open_files_limit":                         dynamicVariable(ScopeGlobal, intRange(0, 1048576), int64(5000)),
		"optimizer_hints":                          dynamicVariable(ScopeBoth, SystemVariableStringType{}, ""),
		"optimizer_prune_level":                    dynamicVariable(ScopeBoth, intRange(0, 1), int64(1)),
		"optimizer_search_depth":                   dynamicVariable(ScopeBoth, intRange(0, 62), int64(62)),
		"optimizer_trace":                          dynamicVariable(ScopeBoth, SystemVariableStringType{}, ""),
		"optimizer_trace_features":                 dynamicVariable(ScopeBoth, SystemVariableStringType{}, ""),
		"optimizer_trace_limit":                    dynamicVariable(ScopeBoth, intRange(0, 2147483647), int64(1)),
		"optimizer_trace_max_mem_size":             dynamicVariable(ScopeBoth, intRange(0, 4294967295), int64(1048576)),
		"optimizer_trace_offset":                   dynamicVariable(ScopeBoth, intRange(-2147483647, 2147483647), int64(-1)),
		"parser_max_mem_size":                      dynamicVariable(ScopeBoth, intRange(10000000, 4294967295), int64(4294967295)),
		"partial_revokes":                          dynamicVariable(ScopeGlobal, SystemVariableBoolType{}, int64(0)),
		"password_require_current":                 dynamicVariable(ScopeGlobal, SystemVariableBoolType{}, int64(0)),
		"persisted_globals_load":                   dynamicVariable(ScopeGlobal, SystemVariableBoolType{}, int64(0)),
		"persist_only_admin_x509_subject":          dynamicVariable(ScopeGlobal, SystemVariableStringType{}, ""),
		"persist_sensitive_variables_in_plaintext": readOnlyVariable(ScopeGlobal, SystemVariableBoolType{}, int64(0)),
		"preload_buffer_size":                      dynamicVariable(ScopeBoth, intRange(1024, 1073741824), int64(32768)),
		"print_identified_with_as_hex":             dynamicVariable(ScopeBoth, SystemVariableBoolType{}, int64(0)),
		"protocol_version":                         readOnlyVariable(ScopeGlobal, intRange(0, 4294967295), int64(10)),
		"proxy_user":                               readOnlyVariable(ScopeSession, SystemVariableStringType{}, ""),
		"pseudo_replica_mode":                      dynamicVariable(ScopeSession, SystemVariableBoolType{}, int64(0)),
		"pseudo_slave_mode":                        dynamicVariable(ScopeSession, SystemVariableBoolType{}, int64(0)),
		"pseudo_thread_id":                         dynamicVariable(ScopeSession, intRange(0, 2147483647), int64(2147483647)),
		"query_alloc_block_size":                   dynamicVariable(ScopeBoth, intRange(1024, 4294966272), int64(8192)),
		"rand_seed1":                               dynamicVariable(ScopeSession, intRange(0, 4294967295), int64(0)),
		"rand_seed2":                               dynamicVariable(ScopeSession, intRange(0, 4294967295), int64(0)),
		"range_optimizer_max_mem_size":             dynamicVariable(ScopeBoth, intRange(0, 4294967295), int64(8388608)),
		"rbr_exec_mode":                            dynamicVariable(ScopeSession, enumValues("STRICT", "IDEMPOTENT"), "STRICT"),
		"read_buffer_size":                         dynamicVariable(ScopeBoth, intRange(8192, 2147479552), int64(131072)),
		"read_only":                                dynamicVariable(ScopeGlobal, SystemVariableBoolType{}, int64(0)),
		"read_rnd_buffer_size":                     dynamicVariable(ScopeBoth, intRange(1, 2147483647), int64(262144)),
		"regexp_stack_limit":                       dynamicVariable(ScopeGlobal, intRange(1, 2147483647), int64(8000000)),
		"regexp_time_limit":                        dynamicVariable(ScopeGlobal, intRange(0, 2147483647), int64(32)),
		"require_row_format":                       dynamicVariable(ScopeSession, SystemVariableBoolType{}, int64(0)),
		"require_secure_transport":                 dynamicVariable(ScopeGlobal, SystemVariableBoolType{}, int64(0)),
		"resultset_metadata":                       dynamicVariable(ScopeSession, enumValues("FULL", "NONE"), "FULL"),
		"runtime_filter_limit_in":                  dynamicVariable(ScopeBoth, intRange(1, 4294967295), int64(10000)),
		"runtime_filter_limit_bloom_filter":        dynamicVariable(ScopeBoth, intRange(1, 4294967295), int64(1000000)),
		"schema_definition_cache":                  dynamicVariable(ScopeGlobal, intRange(256, 524288), int64(256)),
		"secure_file_priv":                         readOnlyVariable(ScopeGlobal, SystemVariableStringType{}, ""),
		"select_into_disk_sync":                    dynamicVariable(ScopeBoth, SystemVariableBoolType{}, int64(0)),
		"select_into_disk_sync_delay":              dynamicVariable(ScopeBoth, intRange(0, 31536000), int64(0)),
		"session_track_gtids":                      dynamicVariable(ScopeSession, enumValues("OFF", "OWN_GTID", "ALL_GTIDS"), "OFF"),
		"session_track_schema":                     dynamicVariable(ScopeBoth, SystemVariableBoolType{}, int64(1)),
		"session_track_state_change":               dynamicVariable(ScopeBoth, SystemVariableBoolType{}, int64(0)),
		"session_track_system_variables": readOnlyVariable(ScopeGlobal,
			SystemVariableStringType{},
			"time_zone, autocommit, character_set_client, character_set_results, character_set_connection",
		),
		"session_track_transaction_info":                   dynamicVariable(ScopeSession, enumValues("OFF", "STATE", "CHARACTERISTICS"), "OFF"),
		"sha256_password_auto_generate_rsa_keys":           dynamicVariable(ScopeGlobal, SystemVariableBoolType{}, int64(1)),
		"sha256_password_proxy_users":                      dynamicVariable(ScopeGlobal, SystemVariableBoolType{}, int64(0)),
		"shared_memory":                                    dynamicVariable(ScopeGlobal, SystemVariableBoolType{}, int64(0)),
		"shared_memory_base_name":                          readOnlyVariable(ScopeGlobal, SystemVariableStringType{}, "MYSQL"),
		"show_create_table_skip_secondary_engine":          dynamicVariable(ScopeSession, SystemVariableBoolType{}, int64(0)),
		"show_create_table_verbosity":                      dynamicVariable(ScopeBoth, SystemVariableBoolType{}, int64(0)),
		"show_gipk_in_create_table_and_information_schema": dynamicVariable(ScopeBoth, SystemVariableBoolType{}, int64(1)),
		"show_old_temporals":                               dynamicVariable(ScopeBoth, SystemVariableBoolType{}, int64(0)),
		"skip_external_locking":                            dynamicVariable(ScopeBoth, SystemVariableBoolType{}, int64(1)),
		"skip_name_resolve":                                dynamicVariable(ScopeBoth, SystemVariableBoolType{}, int64(0)),
		"skip_networking":                                  dynamicVariable(ScopeBoth, SystemVariableBoolType{}, int64(0)),
		"skip_show_database":                               dynamicVariable(ScopeBoth, SystemVariableBoolType{}, int64(0)),
		"slow_query_log":                                   dynamicVariable(ScopeBoth, SystemVariableBoolType{}, int64(0)),
		"slow_launch_time":                                 dynamicVariable(ScopeGlobal, intRange(0, 31536000), int64(2)),
		"socket":                                           readOnlyVariable(ScopeGlobal, SystemVariableStringType{}, "/tmp/mysql.sock"),
		"sql_auto_is_null":                                 dynamicVariable(ScopeBoth, SystemVariableBoolType{}, int64(1)),
		"sql_big_selects":                                  dynamicVariable(ScopeBoth, SystemVariableBoolType{}, int64(0)),
		"sql_buffer_result":                                dynamicVariable(ScopeBoth, SystemVariableBoolType{}, int64(0)),
		"sql_generate_invisible_primary_key":               dynamicVariable(ScopeBoth, SystemVariableBoolType{}, int64(0)),
		"sql_log_off":                                      dynamicVariable(ScopeBoth, SystemVariableBoolType{}, int64(0)),
		"sql_log_bin":                                      dynamicVariable(ScopeBoth, SystemVariableBoolType{}, int64(0)),
		"sql_notes":                                        dynamicVariable(ScopeBoth, SystemVariableBoolType{}, int64(1)),
		"sql_quote_show_create":                            dynamicVariable(ScopeBoth, SystemVariableBoolType{}, int64(1)),
		"sql_require_primary_key":                          dynamicVariable(ScopeBoth, SystemVariableBoolType{}, int64(0)),
		"sql_warnings":                                     dynamicVariable(ScopeBoth, SystemVariableBoolType{}, int64(0)),
		"ssl_cipher":                                       readOnlyVariable(ScopeGlobal, SystemVariableStringType{}, ""),
		"ssl_session_cache_mode":                           dynamicVariable(ScopeGlobal, SystemVariableBoolType{}, int64(1)),
		"ssl_session_cache_timeout":                        dynamicVariable(ScopeGlobal, intRange(0, 84600), int64(300)),
		"stored_program_cache":                             dynamicVariable(ScopeGlobal, intRange(16, 524288), int64(256)),
		"stored_program_definition_cache":                  dynamicVariable(ScopeGlobal, intRange(256, 524288), int64(256)),
		"super_read_only":                                  dynamicVariable(ScopeGlobal, SystemVariableBoolType{}, int64(0)),
		"table_definition_cache":                           dynamicVariable(ScopeGlobal, intRange(400, 524288), int64(500)),
		"table_encryption_privilege_check":                 dynamicVariable(ScopeGlobal, SystemVariableBoolType{}, int64(0)),
		"table_open_cache":                                 dynamicVariable(ScopeGlobal, intRange(1, 524288), int64(4000)),
		"table_open_cache_instances":                       readOnlyVariable(ScopeGlobal, intRange(1, 64), int64(16)),
		"tablespace_definition_cache":                      dynamicVariable(ScopeGlobal, intRange(256, 524288), int64(256)),
		"temptable_max_mmap":                               dynamicVariable(ScopeGlobal, intRange(256, 4294967295), int64(1073741824)),
		"temptable_max_ram":                                dynamicVariable(ScopeGlobal, intRange(2097152, 4294967295), int64(1073741824)),
		"temptable_use_mmap":                               dynamicVariable(ScopeGlobal, SystemVariableBoolType{}, int64(1)),
		"thread_cache_size":                                dynamicVariable(ScopeGlobal, intRange(0, 16384), int64(1)),
		"thread_handling": readOnlyVariable(ScopeGlobal,
			enumValues("no-threads", "one-thread-per-connection", "loaded-dynamically"),
			"one-thread-per-connection",
		),
		"thread_pool_algorithm":                dynamicVariable(ScopeGlobal, intRange(0, 1), int64(0)),
		"thread_pool_dedicated_listeners":      dynamicVariable(ScopeGlobal, SystemVariableBoolType{}, int64(0)),
		"thread_pool_high_priority_connection": dynamicVariable(ScopeGlobal, intRange(0, 1), int64(0)),
		"thread_pool_max_active_query_threads": dynamicVariable(ScopeGlobal, intRange(0, 512), int64(0)),
		"thread_pool_max_transactions_limit":   dynamicVariable(ScopeGlobal, intRange(0, 1000000), int64(0)),
		"thread_pool_max_unused_threads":       dynamicVariable(ScopeGlobal, intRange(0, 4096), int64(0)),
		"thread_pool_prio_kickup_timer":        dynamicVariable(ScopeGlobal, intRange(0, 4294967294), int64(1000)),
		"thread_pool_query_threads_per_group":  dynamicVariable(ScopeGlobal, intRange(1, 4096), int64(1)),
		"thread_pool_size":                     readOnlyVariable(ScopeGlobal, intRange(1, 512), int64(1)),
		"thread_pool_stall_limit":              dynamicVariable(ScopeGlobal, intRange(4, 600), int64(6)),
		"thread_pool_transaction_delay":        dynamicVariable(ScopeGlobal, intRange(0, 300000), int64(0)),
		"transferred":                          dynamicVariable(ScopeSession, SystemVariableBoolType{}, int64(0)),
		"tls_ciphersuites":                     dynamicVariable(ScopeGlobal, SystemVariableStringType{}, ""),
		"tls_version":                          readOnlyVariable(ScopeGlobal, SystemVariableStringType{}, "TLSv1.2,TLSv1.3"),
		"tmp_table_size":                       dynamicVariable(ScopeBoth, intRange(1024, 4294967294), int64(16777216)),
		"transaction_alloc_block_size":         dynamicVariable(ScopeBoth, intRange(1024, 131072), int64(8192)),
		"transaction_prealloc_size":            dynamicVariable(ScopeBoth, intRange(1024, 131072), int64(4096)),
		"unique_checks":                        dynamicVariable(ScopeBoth, SystemVariableBoolType{}, int64(1)),
		"updatable_views_with_limit":           dynamicVariable(ScopeBoth, SystemVariableBoolType{}, int64(1)),
		"use_secondary_engine":                 readOnlyVariable(ScopeGlobal, enumValues("OFF", "ON", "FORCED"), "ON"),
		"version_compile_machine":              readOnlyVariable(ScopeGlobal, SystemVariableStringType{}, machine),
		"version_compile_os":                   readOnlyVariable(ScopeGlobal, SystemVariableStringType{}, system),
		"version_compile_zlib":                 readOnlyVariable(ScopeGlobal, SystemVariableStringType{}, ""),
		"window_partition_algorithm":           dynamicVariable(ScopeSession, enumValues("COST", "SORT", "HASH"), "SORT"),
		"rollup_algorithm":                     dynamicVariable(ScopeSession, enumValues("COST", "SORT", "HASH"), "COST"),
		"windowing_use_high_precision":         dynamicVariable(ScopeBoth, SystemVariableBoolType{}, int64(1)),
		"xa_detach_on_prepare":                 dynamicVariable(ScopeBoth, SystemVariableBoolType{}, int64(1)),
		"version":                              readOnlyVariable(ScopeGlobal, SystemVariableStringType{}, "8.0.30-MatrixOne-v1.0.0"),
		"gtid_purged":                          dynamicVariable(ScopeGlobal, SystemVariableStringType{}, ""),
		"transaction_operator_open_log":        dynamicVariable(ScopeSession, SystemVariableBoolType{}, int64(0)),
		// Inert setting retained for stopped-version rollback; transaction tracing is retired.
		// SET/SHOW use generic variable storage only; there is no tracing consumer.
		// TODO(retire-txn-trace, #29249): remove this declaration and its inert-setting
		// tests once the rollback window excludes collector-bearing versions and
		// client/session initialization no longer sends this setting.
		"mo_sirius_campaign_evidence":   dynamicVariable(ScopeSession, SystemVariableBoolType{}, int64(0)),
		"disable_txn_trace":             dynamicVariable(ScopeSession, SystemVariableBoolType{}, int64(0)),
		"enable_remap_hint":             dynamicVariable(ScopeBoth, SystemVariableBoolType{}, int64(0)),
		enableExplainScheduling:         dynamicVariable(ScopeSession, SystemVariableBoolType{}, int64(0)),
		process.EnableHugePagesVariable: dynamicVariable(ScopeSession, SystemVariableBoolType{}, int64(0)),
		// CNCNT/CNIDX are int32 at the execution boundary. Do not impose a
		// smaller arbitrary cluster-size ceiling here; a value above the resolved
		// candidate count naturally selects the whole eligible pool.
		queryMaxWorkers: hintVariable(ScopeSession, intRange(0, 2147483647), int64(0)),
		queryPoolStrict: hintVariable(ScopeSession, SystemVariableBoolType{}, int64(0)),
		// remap_rewrites holds a JSON object of table-rewrite rules that apply to
		// every query in the session (gated by enable_remap_hint). The value is the
		// same payload as the /*+ {"rewrites": {...}} */ hint, e.g.
		//   set remap_rewrites = '{"db1.t1": "select a, b from db2.t1"}';
		// The bare map form above and the wrapped {"rewrites": {...}} form are both
		// accepted. Setting it to '' clears the session rules.
		// Session-only: the value is validated at SET time by validateRemapRewrites
		// via SetSessionSysVar. ScopeGlobal/ScopeBoth would allow SET GLOBAL to
		// store an unvalidated value that later breaks per-query rewriting.
		"remap_rewrites":                              dynamicVariable(ScopeSession, SystemVariableStringType{}, ""),
		"experimental_ivf_index":                      dynamicVariable(ScopeBoth, SystemVariableBoolType{}, int8(0)),
		"local_csv_workers":                           dynamicVariable(ScopeSession, intRange(0, 16), int64(0)),
		"experimental_parquet_load_parallel":          dynamicVariable(ScopeSession, SystemVariableBoolType{}, int8(0)),
		"experimental_parquet_load_parallel_min_size": dynamicVariable(ScopeSession, intRange(1, 128*1024*1024), int64(128*1024*1024)),
		"ivf_threads_build":                           dynamicVariable(ScopeBoth, intRange(0, 1024), int64(0)),
		"ivf_threads_search":                          dynamicVariable(ScopeBoth, intRange(0, 1024), int64(0)),
		"ivf_preload_entries":                         dynamicVariable(ScopeBoth, SystemVariableBoolType{}, int8(0)),
		"hive_partition_cache_ttl":                    dynamicVariable(ScopeBoth, intRange(0, 86400), int64(0)),
		"hive_partition_cache_max_entries":            dynamicVariable(ScopeBoth, intRange(0, 1048576), int64(1024)),
		"hive_partition_cache_max_bytes":              dynamicVariable(ScopeBoth, intRange(0, 1099511627776), int64(67108864)),
		"hive_partition_list_concurrency":             dynamicVariable(ScopeBoth, intRange(0, 1024), int64(1)),
		"enable_vector_prefilter_by_default":          dynamicVariable(ScopeSession, SystemVariableBoolType{}, int8(0)),
		"enable_vector_auto_mode_by_default":          dynamicVariable(ScopeSession, SystemVariableBoolType{}, int8(1)),
		"vector_membership_ratio":                     dynamicVariable(ScopeBoth, SystemVariableDoubleType{minimum: 0, maximum: 1}, float64(0.01)),
		"vector_auto_exact_blocks":                    dynamicVariable(ScopeBoth, intRange(0, math.MaxInt32), int64(0)),
		"ivf_candidate_factor":                        dynamicVariable(ScopeBoth, intRange(1, 1024), int64(4)),
		"fulltext_bloom_filter_pushdown":              dynamicVariable(ScopeSession, SystemVariableBoolType{}, int8(0)),
		// HOST memory byte budget for the vector/fulltext index cache, read per account. The
		// value on the SYS account (id 0) caps every tenant's resident indexes on the CN
		// together; the value on a tenant caps that tenant alone. 0 -- the default -- means "not
		// set by an operator", and the governor then DERIVES the budget from this machine: a
		// share of total RAM, read from /proc/meminfo and any cgroup limit. So the cache is
		// always accounted and always evictable, without an operator having to pick a number.
		//
		// Device memory has its own budget, max_gpu_index_cache_size: a CN has far more RAM than
		// VRAM, so one number cannot express both.
		// 0, meaning unset. The advertised default used to be a fixed 64 TiB ceiling, which
		// said nothing true about any particular machine and, being non-zero, took priority
		// over the derived budget -- so on a bootstrapped cluster the machine-derived sizing
		// never applied. Defaulting to 0 makes the variable say what the governor does: no
		// operator limit, budget derived from this host.
		"max_index_cache_size": dynamicVariable(ScopeGlobal, intRange(0, math.MaxInt64), int64(0)),
		// DEVICE (VRAM) byte budget for the index cache, the GPU counterpart of
		// max_index_cache_size and read per account the same way: SYS caps the CN, a tenant's
		// value caps that tenant. Only the cuVS algorithms (cagra, ivfpq) charge against it.
		// 0 -- the default -- means "not set by an operator", and the governor derives the budget
		// from the GPUs actually present. A CN with no GPU derives 0 and charges nothing here.
		// 0, meaning unset: the budget comes from a CUDA query of the devices on this CN, not
		// from a constant that guesses at somebody's GPU count. See max_index_cache_size.
		"max_gpu_index_cache_size":       dynamicVariable(ScopeGlobal, intRange(0, math.MaxInt64), int64(0)),
		"probe_limit":                    dynamicVariable(ScopeBoth, intRange(1, catalog.MaxIVFProbeLimit), int64(5)),
		"vector_itopk":                   dynamicVariable(ScopeBoth, intRange(0, math.MaxInt32), int64(0)),
		"vector_max_itopk":               dynamicVariable(ScopeBoth, intRange(0, math.MaxInt32), int64(0)),
		"vector_max_nprobe":              dynamicVariable(ScopeBoth, intRange(0, math.MaxInt32), int64(0)),
		"kmeans_train_percent":           dynamicVariable(ScopeBoth, SystemVariableDoubleType{minimum: 0, maximum: 100}, float64(10)),
		"kmeans_max_iteration":           dynamicVariable(ScopeBoth, intRange(10, 500), int64(20)),
		"disable_agg_statement":          hintVariable(ScopeSession, SystemVariableBoolType{}, int64(0)),
		"experimental_fulltext_index":    dynamicVariable(ScopeBoth, SystemVariableBoolType{}, int8(0)),
		"experimental_fulltext2_index":   dynamicVariable(ScopeBoth, SystemVariableBoolType{}, int8(0)),
		fulltext.FulltextRelevancyAlgo:   dynamicVariable(ScopeBoth, SystemVariableStringType{}, fulltext.FulltextRelevancyAlgo_tfidf),
		fulltext2.Fulltext2RelevancyAlgo: dynamicVariable(ScopeBoth, SystemVariableStringType{}, fulltext2.Fulltext2RelevancyAlgo_bm25),
		"experimental_hnsw_index":        dynamicVariable(ScopeBoth, SystemVariableBoolType{}, int8(0)),
		"hnsw_threads_build":             dynamicVariable(ScopeBoth, intRange(0, 1024), int64(0)),
		"hnsw_threads_search":            dynamicVariable(ScopeBoth, intRange(0, 1024), int64(0)),
		"fulltext2_threads_search":       dynamicVariable(ScopeBoth, intRange(0, 1024), int64(0)),
		"fulltext2_threads_build":        dynamicVariable(ScopeBoth, intRange(0, 1024), int64(0)),
		"fulltext2_search_df_cutoff":     dynamicVariable(ScopeBoth, SystemVariableDoubleType{minimum: 0, maximum: 1}, float64(0)),
		"hnsw_max_index_capacity":        dynamicVariable(ScopeBoth, intRange(0, 5000000000), int64(0)),
		"experimental_cagra_index":       dynamicVariable(ScopeBoth, SystemVariableBoolType{}, int8(0)),
		"cagra_threads_build":            dynamicVariable(ScopeBoth, intRange(0, 1024), int64(0)),
		"cagra_threads_search":           dynamicVariable(ScopeBoth, intRange(0, 1024), int64(0)),
		"cagra_max_index_capacity":       dynamicVariable(ScopeBoth, intRange(0, 5000000000), int64(0)),
		"cagra_batch_window":             dynamicVariable(ScopeBoth, intRange(0, 5000000000), int64(0)),
		// gpu_multi_simulation is a test-only seam: when >= 2 it makes the GPU vector
		// index present N logical GPUs (all mapped to physical device 0) so SHARDED /
		// REPLICATED distribution modes can be exercised on a single-GPU machine.
		// 0 (default) / 1 use the real device list. See pkg/vectorindex.SimulateDevices.
		"gpu_multi_simulation":                            dynamicVariable(ScopeBoth, intRange(0, 8), int64(0)),
		"experimental_ivfpq_index":                        dynamicVariable(ScopeBoth, SystemVariableBoolType{}, int8(0)),
		"ivfpq_threads_build":                             dynamicVariable(ScopeBoth, intRange(0, 1024), int64(0)),
		"ivfpq_threads_search":                            dynamicVariable(ScopeBoth, intRange(0, 1024), int64(0)),
		"ivfpq_max_index_capacity":                        dynamicVariable(ScopeBoth, intRange(0, 5000000000), int64(0)),
		"ivfpq_batch_window":                              dynamicVariable(ScopeBoth, intRange(0, 5000000000), int64(0)),
		"validate_password":                               dynamicVariable(ScopeGlobal, SystemVariableBoolType{}, int64(0)),
		"validate_password.check_user_name":               dynamicVariable(ScopeGlobal, SystemVariableBoolType{}, int64(1)),
		"validate_password.changed_characters_percentage": dynamicVariable(ScopeGlobal, intRange(0, 100), int64(0)),
		"validate_password.policy":                        dynamicVariable(ScopeGlobal, intRange(0, 1), int64(0)),
		"validate_password.length":                        dynamicVariable(ScopeGlobal, intRange(0, 1024), int64(8)),
		"validate_password.mixed_case_count":              dynamicVariable(ScopeGlobal, intRange(0, 128), int64(1)),
		"validate_password.number_count":                  dynamicVariable(ScopeGlobal, intRange(0, 128), int64(1)),
		"validate_password.special_char_count":            dynamicVariable(ScopeGlobal, intRange(0, 128), int64(1)),
		"default_password_lifetime":                       dynamicVariable(ScopeGlobal, intRange(0, 65535), int64(0)),
		"password_history":                                dynamicVariable(ScopeGlobal, intRange(0, 4294967295), int64(0)),
		"password_reuse_interval":                         dynamicVariable(ScopeGlobal, intRange(0, 4294967295), int64(0)),
		"connection_control_failed_connections_threshold": dynamicVariable(ScopeGlobal, intRange(0, 4294967295), int64(3)),
		"connection_control_max_connection_delay":         dynamicVariable(ScopeGlobal, intRange(0, 2147483647), int64(0)),
		"validnode_checking":                              dynamicVariable(ScopeGlobal, SystemVariableBoolType{}, int64(0)),
		"invited_nodes":                                   dynamicVariable(ScopeGlobal, SystemVariableStringType{}, "*"),
		"profiling_history_size":                          dynamicVariable(ScopeBoth, intRange(0, 100), int64(15)),
		"optimizer_switch": dynamicVariable(ScopeBoth,
			SystemVariableStringType{},
			"index_merge=on,index_merge_union=on,index_merge_sort_union=on,index_merge_intersection=on,engine_condition_pushdown=on,index_condition_pushdown=on,mrr=on,mrr_cost_based=on,block_nested_loop=on,batched_key_access=off,materialization=on,semijoin=on,loosescan=on,firstmatch=on,duplicateweedout=on,subquery_materialization_cost_based=on,use_index_extensions=on,condition_fanout_filter=on,derived_merge=on,use_invisible_indexes=off,skip_scan=on,hash_join=on,subquery_to_derived=off,prefer_ordering_index=on,hypergraph_optimizer=off,derived_condition_pushdown=on,hash_set_operations=on",
		),
		"mo_table_stats.force_update":      dynamicVariable(ScopeSession, SystemVariableStringType{}, ""),
		"mo_table_stats.use_old_impl":      dynamicVariable(ScopeSession, SystemVariableStringType{}, ""),
		"mo_table_stats.reset_update_time": dynamicVariable(ScopeSession, SystemVariableStringType{}, ""),
		"agg_spill_mem":                    dynamicVariable(ScopeBoth, intRange(0, common.TiB), int64(0)),
		// gpu_mode toggles vector-index dispatch (brute force,
		// kmeans, adhoc brute force, pairwise distance) between
		// the cuvs GPU path and the CPU fallback. The Default
		// reads gpumode.GpuMode, which is flipped to true at
		// init() in -tags gpu builds and stays false otherwise —
		// so the sysvar default matches the binary's build tag.
		// Per-session `SET gpu_mode = 0/1` overrides the default;
		// dispatch sites consult gpumode.EffectiveGpuMode.
		"gpu_mode":       dynamicVariable(ScopeSession, SystemVariableBoolType{}, gpumode.GpuModeDefaultInt8()),
		"join_spill_mem": dynamicVariable(ScopeBoth, intRange(0, common.TiB), int64(0)),
		"sort_spill_mem": dynamicVariable(ScopeBoth, intRange(0, common.TiB), int64(0)),
		"max_dop":        dynamicVariable(ScopeBoth, intRange(0, math.MaxInt32), int64(0)),
	}
}

func updateTimeZone(ctx context.Context, sess *Session, sv *SystemVariables, name string, val interface{}) error {
	stored, loc, err := resolveTimeZone(ctx, val)
	if err != nil {
		return err
	}
	sv.Set(name, stored)
	sess.SetTimeZone(loc)
	return nil
}

// resolveTimeZone validates a time_zone value and returns the spelling to
// store and its location. SET GLOBAL uses it too, so an unknown zone is
// rejected before it is persisted for every new session.
func resolveTimeZone(ctx context.Context, val interface{}) (string, *time.Location, error) {
	originalTzStr, ok := val.(string)
	if !ok {
		return "", nil, moerr.NewWrongDatetimeSpec(ctx, fmt.Sprintf("%v", val))
	}
	originalTzStr = strings.TrimSpace(originalTzStr)
	tzStr := strings.ToLower(originalTzStr)
	if tzStr == "system" {
		return "SYSTEM", time.Local, nil
	} else if len(tzStr) > 0 && (tzStr[0] == '-' || tzStr[0] == '+') {
		if len(tzStr) != 5 && len(tzStr) != 6 {
			return "", nil, moerr.NewWrongDatetimeSpec(ctx, tzStr)
		}

		minIdx := 3
		if tzStr[1] < '0' || tzStr[1] > '9' {
			return "", nil, moerr.NewWrongDatetimeSpec(ctx, tzStr)
		}
		hour := int(tzStr[1] - '0')
		if tzStr[2] != ':' {
			if tzStr[2] < '0' || tzStr[2] > '9' {
				return "", nil, moerr.NewWrongDatetimeSpec(ctx, tzStr)
			}
			hour = hour*10 + int(tzStr[2]-'0')
			minIdx = 4
			if tzStr[3] != ':' {
				return "", nil, moerr.NewWrongDatetimeSpec(ctx, tzStr)
			}
		}

		if minIdx != len(tzStr)-2 {
			return "", nil, moerr.NewWrongDatetimeSpec(ctx, tzStr)
		}
		if tzStr[minIdx] < '0' || tzStr[minIdx] > '9' {
			return "", nil, moerr.NewWrongDatetimeSpec(ctx, tzStr)
		}
		minute := int(tzStr[minIdx]-'0') * 10
		if tzStr[minIdx+1] < '0' || tzStr[minIdx+1] > '9' {
			return "", nil, moerr.NewWrongDatetimeSpec(ctx, tzStr)
		}
		minute += int(tzStr[minIdx+1] - '0')
		if minute >= 60 {
			return "", nil, moerr.NewWrongDatetimeSpec(ctx, tzStr)
		}

		minute += hour * 60

		if tzStr[0] == '-' {
			if minute >= 14*60 {
				return "", nil, moerr.NewWrongDatetimeSpec(ctx, tzStr)
			}
			return tzStr, time.FixedZone("FixedZone", -minute*60), nil
		}
		if minute > 14*60 {
			return "", nil, moerr.NewWrongDatetimeSpec(ctx, tzStr)
		}
		return tzStr, time.FixedZone("FixedZone", minute*60), nil
	} else {
		// Handle common timezone aliases first
		// These work even when timezone database is not available
		var loc *time.Location
		switch tzStr {
		case "utc":
			// UTC is a special case - Go's time.LoadLocation("UTC") works without timezone database
			// but time.LoadLocation("utc") requires it. Use time.UTC directly to avoid dependency.
			loc = time.UTC
			return "UTC", loc, nil
		default:
			// Try to load from system timezone database
			// IANA timezone names are case-sensitive (e.g., "Asia/Shanghai", "America/New_York")
			// We use the original case as provided by the user
			var err error
			loc, err = time.LoadLocation(originalTzStr)
			if err != nil {
				return "", nil, err
			}
			return originalTzStr, loc, nil
		}
	}
}

func getSystemTimeZone() string {
	tz, _ := time.Now().Zone()
	return tz
}

func valueIsBoolTrue(value interface{}) (bool, error) {
	svbt := SystemVariableBoolType{}
	newValue, err2 := svbt.Convert(value)
	if err2 != nil {
		return false, err2
	}
	return svbt.IsTrue(newValue), nil
}

type UserDefinedVar struct {
	Value interface{}
	Sql   string
	IsBin bool
	// Type is the type of the value at the time the variable was assigned.
	// User variables are exposed to the planner as text values for wire
	// compatibility, but MySQL fixes their effective type at statement start.
	// Keeping the assignment type here prevents a numeric sibling operand from
	// silently narrowing a decimal or floating-point variable.
	Type planpb.Type
	// RegexpStringResult retains only the assignment result-category history
	// needed by unsized binary CAST compatibility. It never supplies the
	// ordinary SQL or prepared-parameter conversion type of a NULL value.
	RegexpStringResult  bool
	RuntimeStringDomain types.RuntimeStringDomain
	// Replayable is true only when the proxy can replay the assignment as a
	// captured raw COM_QUERY SET statement during legacy migration.
	Replayable bool
}

// prepareParamKind is the conversion kind the variable's value has as a
// prepared parameter, derived from its type.
func (v *UserDefinedVar) prepareParamKind() types.StringConversionKind {
	if v.Type.Id != 0 {
		return prepareParamKindFromType(types.T(v.Type.Id))
	}
	return prepareParamKindFromValue(v.Value)
}

// userVariableRegexpStringResult models MySQL's user-variable result category,
// not its physical SQL type. JSON and temporal values are string results too;
// numeric, Boolean, BIT and YEAR values are not.
func userVariableRegexpStringResult(typ planpb.Type) bool {
	oid := types.T(typ.Id)
	return oid != types.T_any && oid != types.T_bool && oid != types.T_year && !oid.ToType().IsNumeric()
}

// inferUserDefinedVarType supplies a conservative type for callers which set
// a variable without an explicit expression type (for example tests and
// stored-procedure helpers). Expression evaluation records the exact plan
// type separately when it is available.
func inferUserDefinedVarType(value interface{}) planpb.Type {
	var oid types.T
	switch v := value.(type) {
	case bool:
		oid = types.T_bool
	case int, int8, int16, int32, int64:
		oid = types.T_int64
	case uint, uint8, uint16, uint32, uint64:
		oid = types.T_uint64
	case float32:
		oid = types.T_float32
	case float64:
		oid = types.T_float64
	case types.Date:
		oid = types.T_date
	case types.Time:
		oid = types.T_time
	case types.Datetime:
		oid = types.T_datetime
	case types.Timestamp:
		oid = types.T_timestamp
	case bytejson.ByteJson:
		oid = types.T_json
	case types.Decimal64:
		oid = types.T_decimal64
	case types.Decimal128:
		oid = types.T_decimal128
	case types.Decimal256:
		oid = types.T_decimal256
	case types.Enum:
		oid = types.T_enum
	case types.MoYear:
		oid = types.T_year
	case types.Uuid:
		oid = types.T_uuid
	case types.TS:
		oid = types.T_TS
	case types.Rowid:
		oid = types.T_Rowid
	case types.Blockid:
		oid = types.T_Blockid
	case []byte:
		oid = types.T_varbinary
	case []float32:
		return planpb.Type{Id: int32(types.T_array_float32), Width: int32(len(v))}
	case []float64:
		return planpb.Type{Id: int32(types.T_array_float64), Width: int32(len(v))}
	case []types.BF16:
		return planpb.Type{Id: int32(types.T_array_bf16), Width: int32(len(v))}
	case []types.Float16:
		return planpb.Type{Id: int32(types.T_array_float16), Width: int32(len(v))}
	case []int8:
		return planpb.Type{Id: int32(types.T_array_int8), Width: int32(len(v))}
	case types.BlockScaledValue:
		return planpb.Type{Id: int32(v.Oid), Width: int32(types.BlockScaledDim(v.Cell))}
	case nil:
		oid = types.T_any
	default:
		oid = types.T_text
	}
	return planpb.Type{Id: int32(oid)}
}

func prepareParamKindFromType(oid types.T) types.StringConversionKind {
	switch oid {
	case types.T_bit, types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_year:
		return types.StringConversionInteger
	case types.T_float32, types.T_float64, types.T_bf16, types.T_float16, types.T_float8, types.T_float4:
		return types.StringConversionFloat
	case types.T_decimal64, types.T_decimal128, types.T_decimal256:
		return types.StringConversionDecimal
	case types.T_bool:
		return types.StringConversionBoolean
	default:
		return types.StringConversionString
	}
}

func prepareParamKindFromValue(value any) types.StringConversionKind {
	switch value.(type) {
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, types.MoYear:
		return types.StringConversionInteger
	case float32, float64:
		return types.StringConversionFloat
	case types.Decimal64, types.Decimal128, types.Decimal256:
		return types.StringConversionDecimal
	case bool:
		return types.StringConversionBoolean
	default:
		return types.StringConversionString
	}
}

func autocommitValue(ses FeSession) (bool, error) {
	value, err := ses.GetSessionSysVar("autocommit")
	if err != nil {
		return false, err
	}
	autocommit, err := valueIsBoolTrue(value)
	if err != nil {
		return false, err
	}
	return autocommit, err
}
