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
	"maps"
	"math"
	bits2 "math/bits"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fulltext"
	"github.com/matrixorigin/matrixone/pkg/fulltext2"
	"github.com/matrixorigin/matrixone/pkg/util/gpumode"
)

// defaultLockWaitTimeoutSeconds is the transitional frontend fallback. Long
// internal jobs should supply a task-owned deadline instead of relying on it.
const defaultLockWaitTimeoutSeconds int64 = defines.DefaultLockWaitTimeoutSeconds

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

type SystemVariableBoolType struct {
	name string
}

func InitSystemVariableBoolType(name string) SystemVariableBoolType {
	return SystemVariableBoolType{
		name: name,
	}
}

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
	name    string
	minimum int64
	maximum int64
	//-1 ?
	maybeMinusOne bool
}

func InitSystemVariableIntType(name string, minimum, maximum int64, maybeMinusOne bool) SystemVariableIntType {
	return SystemVariableIntType{
		name:          name,
		minimum:       minimum,
		maximum:       maximum,
		maybeMinusOne: maybeMinusOne,
	}
}

func (svit SystemVariableIntType) String() string {
	return "INT"
}

func (svit SystemVariableIntType) Convert(value interface{}) (interface{}, error) {
	cv1 := func(x int64) (interface{}, error) {
		if x >= svit.minimum && x <= svit.maximum {
			return x, nil
		} else if svit.maybeMinusOne && x == -1 {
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
	case bool:
		if v {
			return cv1(1)
		}
		return cv1(0)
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
	name    string
	minimum uint64
	maximum uint64
}

func InitSystemVariableUintType(name string, minimum, maximum uint64) SystemVariableUintType {
	return SystemVariableUintType{
		name:    name,
		minimum: minimum,
		maximum: maximum,
	}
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
	case bool:
		if v {
			return cv1(1)
		}
		return cv1(0)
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
	name    string
	minimum float64
	maximum float64
}

func InitSystemVariableDoubleType(name string, minimum, maximum float64) SystemVariableDoubleType {
	return SystemVariableDoubleType{
		name:    name,
		minimum: minimum,
		maximum: maximum,
	}
}

func (svdt SystemVariableDoubleType) String() string {
	return "DOUBLE"
}

func (svdt SystemVariableDoubleType) Convert(value interface{}) (interface{}, error) {
	cv1 := func(x float64) (interface{}, error) {
		if x >= svdt.minimum && x <= svdt.maximum {
			if x == 0 {
				return float64(0), nil
			}
			return x, nil
		}
		return nil, errorConvertToDoubleFailed
	}

	switch v := value.(type) {
	case bool:
		if v {
			return cv1(1)
		}
		return cv1(0)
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
	name string
	//tag name -> id
	tagName2Id map[string]int

	// id -> tag name
	id2TagName []string
}

func InitSystemSystemEnumType(name string, values ...string) SystemVariableEnumType {
	if len(values) > 65535 {
		panic(errorEnumHasMoreThan65535Values)
	}
	tagName2Id := make(map[string]int)
	for i, value := range values {
		tagName2Id[strings.ToLower(value)] = i
	}
	return SystemVariableEnumType{
		name:       name,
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
			if bld.Len() != 0 {
				bld.WriteByte(',')
			}
			bld.WriteString(v)
		}
	}

	return bld.String(), nil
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

func InitSystemVariableSetType(name string, values ...string) SystemVariableSetType {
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

type SystemVariableStringType struct {
	name string
}

func InitSystemVariableStringType(name string) SystemVariableStringType {
	return SystemVariableStringType{
		name: name,
	}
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
	Name string

	// scope of the system variable includes Global,Session,Both
	Scope Scope

	// can be changed during runtime
	Dynamic bool

	//can be set for single query by SET_VAR()
	SetVarHintApplies bool

	Type SystemVariableType

	Default interface{}
}

func (sv SystemVariable) GetName() string {
	return sv.Name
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
	return m.load(accountId, ses, ctx, bh, nil)
}

// A login must keep its own catalog read even when a concurrent local SET
// GLOBAL prevents publication of that read into the shared account cache.
func (m *GlobalSysVarsMgr) load(accountId uint32, ses *Session, ctx context.Context, bh BackgroundExec, login *SystemVariables) (*SystemVariables, error) {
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
	if login != nil {
		login.mp = maps.Clone(sysVarsMp)
	}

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
	name = strings.ToLower(name)
	return sv.mp[name]
}

func (sv *SystemVariables) Set(name string, value interface{}) {
	sv.mu.Lock()
	defer sv.mu.Unlock()
	name = strings.ToLower(name)
	sv.mp[name] = value
	sv.mutationGeneration++
}

// MySQL default collation IDs for the charsets in the protocol catalog.
var charsetDefaultCollationIDs = []int{
	1, 3, 4, 6, 7, 8, 9, 10, 11, 12, 13, 16, 18, 19, 22, 24, 25, 26, 28, 30, 32,
	33, 35, 36, 37, 38, 39, 40, 41, 51, 54, 56, 57, 59, 60, 63, 92, 95, 97, 248, 255,
}

func (ses *Session) resolveSetNames(ctx context.Context, charset, collation string, explicitCollation bool, staged *setVariableOverlay) (string, string, error) {
	charset = strings.ToLower(charset)
	if charset == "utf8mb3" {
		charset = "utf8"
	}
	switch charset {
	case "ucs2", "utf16", "utf16le", "utf32":
		return "", "", moerr.NewWrongValueForVar(ctx, "character_set_client", charset)
	}
	defaultCollation := ""
	for _, id := range charsetDefaultCollationIDs {
		entry := collationID2CharsetAndName[id]
		if entry.charset == charset {
			defaultCollation = entry.collationName
			break
		}
	}
	if defaultCollation == "" {
		return "", "", moerr.NewUnknownCharacterSet(ctx, charset)
	}
	if !explicitCollation {
		collation = defaultCollation
		if charset == "utf8mb4" {
			value, err := ses.GetSessionSysVar("default_collation_for_utf8mb4")
			if err != nil {
				return "", "", err
			}
			collation = value.(string)
			if staged != nil {
				if value, ok := staged.session["default_collation_for_utf8mb4"].(string); ok {
					collation = value
				}
			}
		}
	} else {
		collation = strings.ToLower(collation)
		if suffix, ok := strings.CutPrefix(collation, "utf8mb3_"); ok {
			collation = "utf8_" + suffix
		}
		var owner string
		for _, entry := range collationID2CharsetAndName {
			if entry.collationName == collation {
				owner = entry.charset
				break
			}
		}
		if owner == "" {
			return "", "", moerr.NewUnknownCollation(ctx, collation)
		}
		if owner != charset {
			return "", "", moerr.NewCollationCharsetMismatch(ctx, collation, charset)
		}
	}

	return charset, collation, nil
}

func (ses *Session) applySetNames(charset, collation string) {
	vars := ses.sessionVariablesForWrite()
	vars.mu.Lock()
	defer vars.mu.Unlock()
	vars.mp["character_set_client"] = charset
	vars.mp["character_set_connection"] = charset
	vars.mp["character_set_results"] = charset
	vars.mp["collation_connection"] = collation
	vars.mutationGeneration++
}

func canonicalSystemVariableName(name string) string {
	name = strings.ToLower(name)
	switch name {
	case "innodb_lock_wait_timeout":
		return "lock_wait_timeout"
	case "tx_isolation":
		return "transaction_isolation"
	case "tx_read_only":
		return "transaction_read_only"
	default:
		return name
	}
}

const (
	enableExplainScheduling = "enable_explain_scheduling"
	maxPreparedStmtCount    = "max_prepared_stmt_count"
	queryMaxWorkers         = "query_max_workers"
	queryPoolStrict         = "query_pool_strict"
)

var gSysVarsDefs = newSystemVariableDefs()

func newSystemVariableDefs() map[string]SystemVariable {
	type accessMode uint8
	const (
		readOnly accessMode = iota
		dynamic
		dynamicWithHint
	)

	// Reserve space for the definitions below. The map grows as needed.
	defs := make(map[string]SystemVariable, 400)
	register := func(name string, def SystemVariable) {
		if _, exists := defs[name]; exists {
			panic("duplicate system variable " + name)
		}
		def.Name = name
		defs[name] = def
	}
	define := func(name string, scope Scope, mode accessMode, typ SystemVariableType, defaultValue any) {
		register(name, SystemVariable{
			Scope:             scope,
			Dynamic:           mode != readOnly,
			SetVarHintApplies: mode == dynamicWithHint,
			Type:              typ,
			Default:           defaultValue,
		})
	}

	intVar := func(name string, scope Scope, mode accessMode, min, max, defaultValue int64) {
		define(name, scope, mode, InitSystemVariableIntType(name, min, max, false), defaultValue)
	}
	uintVar := func(name string, scope Scope, mode accessMode, min, max, defaultValue uint64) {
		define(name, scope, mode, InitSystemVariableUintType(name, min, max), defaultValue)
	}
	doubleVar := func(name string, scope Scope, mode accessMode, min, max, defaultValue float64) {
		define(name, scope, mode, InitSystemVariableDoubleType(name, min, max), defaultValue)
	}
	// Boolean defaults use both int8 and int64. Session reads expose the original type.
	boolVar := func(name string, scope Scope, mode accessMode, defaultValue any) {
		define(name, scope, mode, InitSystemVariableBoolType(name), defaultValue)
	}
	stringVar := func(name string, scope Scope, mode accessMode, defaultValue string) {
		define(name, scope, mode, InitSystemVariableStringType(name), defaultValue)
	}
	enumVar := func(name string, scope Scope, mode accessMode, defaultValue string, choices ...string) {
		define(name, scope, mode, InitSystemSystemEnumType(name, choices...), defaultValue)
	}
	setVar := func(name string, scope Scope, mode accessMode, defaultValue string, choices ...string) {
		define(name, scope, mode, InitSystemVariableSetType(name, choices...), defaultValue)
	}

	intVar("port", ScopeGlobal, readOnly, 0, 65535, 6001)
	stringVar("host", ScopeGlobal, readOnly, "0.0.0.0")
	intVar("max_allowed_packet", ScopeBoth, dynamic, 1024, 1073741824, 67108864)
	stringVar("version_comment", ScopeGlobal, readOnly, "MatrixOne")
	stringVar("server_id", ScopeGlobal, readOnly, "")
	enumVar("tx_isolation", ScopeBoth, dynamic, "REPEATABLE-READ",
		"READ-UNCOMMITTED", "READ-COMMITTED", "REPEATABLE-READ", "SERIALIZABLE")

	intVar("testglobalvar_dyn", ScopeGlobal, dynamic, 0, 100, 0)
	intVar("testglobalvar_nodyn", ScopeGlobal, readOnly, 0, 100, 0)
	intVar("testsessionvar_dyn", ScopeSession, dynamic, 0, 100, 0)
	intVar("testsessionvar_nodyn", ScopeSession, readOnly, 0, 100, 0)
	stringVar(ProtectedDatabases, ScopeGlobal, dynamic, "")
	intVar("testbothvar_dyn", ScopeBoth, dynamic, 0, 100, 0)
	intVar("testbotchvar_nodyn", ScopeBoth, readOnly, 0, 100, 0)

	stringVar("character_set_client", ScopeBoth, dynamic, "utf8mb4")
	stringVar("character_set_server", ScopeBoth, dynamic, "utf8mb4")
	stringVar("character_set_database", ScopeBoth, dynamic, "utf8mb4")
	stringVar("character_set_connection", ScopeBoth, dynamic, "utf8mb4")
	stringVar("character_set_results", ScopeBoth, dynamic, "utf8mb4")

	stringVar("cl_host", ScopeBoth, dynamic, "CGO")
	stringVar("cl_runtime", ScopeBoth, dynamic, "C")

	stringVar("collation_connection", ScopeBoth, dynamic, "default")
	stringVar("collation_server", ScopeGlobal, dynamic, "utf8mb4_bin")
	stringVar("license", ScopeGlobal, dynamic, "APACHE")

	boolVar("autocommit", ScopeBoth, dynamic, int64(1))

	setVar("sql_mode", ScopeBoth, dynamicWithHint,
		"ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION,NO_ZERO_DATE,"+
			"NO_ZERO_IN_DATE,ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES",
		"ANSI", "TRADITIONAL", "ALLOW_INVALID_DATES", "ANSI_QUOTES", "ERROR_FOR_DIVISION_BY_ZERO",
		"HIGH_NOT_PRECEDENCE", "IGNORE_SPACE", "MATRIXONE_NATIVE", "NO_AUTO_VALUE_ON_ZERO",
		"NO_BACKSLASH_ESCAPES", "NO_DIR_IN_CREATE", "NO_ENGINE_SUBSTITUTION",
		"NO_UNSIGNED_SUBTRACTION", "NO_ZERO_DATE", "NO_ZERO_IN_DATE", "ONLY_FULL_GROUP_BY",
		"PAD_CHAR_TO_FULL_LENGTH", "PIPES_AS_CONCAT", "REAL_AS_FLOAT", "STRICT_ALL_TABLES",
		"STRICT_TRANS_TABLES", "TIME_TRUNCATE_FRACTIONAL",
	)

	enumVar("completion_type", ScopeBoth, dynamic, "NO_CHAIN", "NO_CHAIN", "CHAIN", "RELEASE")
	stringVar("time_zone", ScopeBoth, dynamicWithHint, "SYSTEM")

	intVar("auto_increment_increment", ScopeBoth, dynamicWithHint, 1, 65535, 1)
	intVar("auto_increment_offset", ScopeBoth, dynamicWithHint, 1, 65535, 1)

	stringVar("init_connect", ScopeGlobal, dynamic, "")
	intVar("interactive_timeout", ScopeBoth, dynamicWithHint, 1, 31536000, 86400)
	intVar("lower_case_table_names", ScopeGlobal, dynamic, 0, 2, 1)
	intVar("net_write_timeout", ScopeBoth, dynamic, 1, 31536000, 60)
	stringVar("system_time_zone", ScopeGlobal, readOnly, getSystemTimeZone())
	enumVar("transaction_isolation", ScopeBoth, dynamic, "REPEATABLE-READ",
		"READ-UNCOMMITTED", "READ-COMMITTED", "REPEATABLE-READ", "SERIALIZABLE")
	intVar("wait_timeout", ScopeBoth, dynamic, 1, 2147483, 86400)

	intVar("sql_safe_updates", ScopeBoth, dynamic, 0, 1, 0)
	intVar("profiling", ScopeBoth, dynamic, 0, 1, 0)
	intVar("performance_schema", ScopeBoth, dynamic, 0, 1, 0)
	intVar("transaction_read_only", ScopeBoth, dynamic, 0, 1, 0)
	intVar("tx_read_only", ScopeBoth, dynamic, 0, 1, 0)
	uintVar("sql_select_limit", ScopeBoth, dynamic, 0, math.MaxUint64, math.MaxUint64)

	boolVar("save_query_result", ScopeBoth, dynamic, int64(0))
	uintVar("query_result_timeout", ScopeBoth, dynamic, 0, math.MaxUint64, 24)
	uintVar("query_result_maxsize", ScopeBoth, dynamic, 0, math.MaxUint64, 100)

	// By default an error rolls back one statement. This switch extends that
	// rollback to the whole transaction. Warnings never trigger a rollback.
	boolVar("mo_rollback_txn_on_error", ScopeBoth, dynamic, int8(0))
	// This selects the actual transaction operator's isolation for the task
	// service pool. Older CNs that lack the capability reject the variable.
	boolVar(defines.TaskLeaseSnapshotSysVar, ScopeSession, dynamic, int8(0))
	// Keep schema and commit semantics stable unless a client opts in.
	boolVar("mo_mysql_ddl_compat", ScopeSession, dynamic, int8(0))
	// Reporting changed rows requires reading the old values on every UPDATE.
	boolVar("mo_update_changed_rows", ScopeBoth, dynamic, int8(0))
	boolVar("mo_pk_check_by_dn", ScopeSession, dynamic, int8(0))

	intVar("net_buffer_length", ScopeBoth, dynamic, 1024, 1048576, 16384)
	boolVar("enable_privilege_cache", ScopeBoth, dynamic, int64(1))
	boolVar("clear_privilege_cache", ScopeSession, dynamic, int64(0))
	boolVar("foreign_key_checks", ScopeBoth, dynamic, int64(1))

	stringVar("authentication_policy", ScopeGlobal, dynamic, "*")
	intVar("authentication_windows_log_level", ScopeGlobal, readOnly, 0, 4, 2)
	boolVar("authentication_windows_use_principal_name", ScopeGlobal, readOnly, int64(1))
	boolVar("automatic_sp_privileges", ScopeGlobal, dynamic, int64(1))
	boolVar("auto_generate_certs", ScopeGlobal, readOnly, int64(1))
	boolVar("avoid_temporal_upgrade", ScopeGlobal, dynamic, int64(0))
	intVar("back_log", ScopeGlobal, readOnly, 1, 65535, 1)
	stringVar("basedir", ScopeGlobal, readOnly, "")
	boolVar("big_tables", ScopeBoth, dynamic, int64(0))
	stringVar("bind_address", ScopeGlobal, readOnly, "*")
	stringVar("block_encryption_mode", ScopeBoth, dynamic, "aes-128-ecb")
	stringVar("build_id", ScopeGlobal, readOnly, "")

	intVar("bulk_insert_buffer_size", ScopeBoth, dynamicWithHint, 0, 4294967295, 8388608)
	intVar("caching_sha2_password_digest_rounds", ScopeGlobal, readOnly, 5000, 4095000, 5000)
	boolVar("caching_sha2_password_auto_generate_rsa_keys", ScopeGlobal, readOnly, int64(1))
	stringVar("caching_sha2_password_private_key_path", ScopeGlobal, readOnly, "private_key.pem")
	stringVar("character_set_filesystem", ScopeBoth, dynamic, "binary")
	stringVar("character_set_system", ScopeGlobal, readOnly, "utf8mb3")

	stringVar("character_sets_dir", ScopeGlobal, readOnly, "")
	boolVar("check_proxy_users", ScopeGlobal, dynamic, int64(0))
	stringVar("collation_database", ScopeBoth, dynamic, "utf8mb4_0900_ai_ci")
	enumVar("concurrent_insert", ScopeGlobal, dynamic, "AUTO", "NEVER", "AUTO", "ALWAYS", "0", "1", "2")
	intVar("connect_timeout", ScopeGlobal, dynamic, 2, 31536000, 10)
	intVar("connection_memory_chunk_size", ScopeBoth, dynamic, 0, 536870912, 8192)
	intVar("connection_memory_limit", ScopeBoth, dynamic, 0, math.MaxInt64, math.MaxInt64)
	boolVar("core_file", ScopeGlobal, readOnly, int64(0))
	boolVar("create_admin_listener_thread", ScopeGlobal, readOnly, int64(0))
	intVar("cte_max_recursion_depth", ScopeBoth, dynamic, 0, 4294967295, 1000)

	// cte_max_memory_bytes is an approximate per-query, per-CN OOM circuit
	// breaker for batches retained by recursive CTEs, not byte-exact billing
	// for all operators in the statement. Zero disables the circuit breaker.
	intVar("cte_max_memory_bytes", ScopeBoth, dynamic, 0, 1099511627776, 1073741824)

	stringVar("datadir", ScopeGlobal, readOnly, "")

	stringVar("debug", ScopeBoth, dynamic, "/tmp/mysqld.trace")
	stringVar("debug_sync", ScopeSession, dynamic, "")
	boolVar("debug_break", ScopeSession, dynamic, int64(0))

	enumVar("default_authentication_plugin", ScopeGlobal, readOnly, "caching_sha2_password",
		"mysql_native_password", "sha256_password", "caching_sha2_password")
	enumVar("default_collation_for_utf8mb4", ScopeBoth, dynamic, "utf8mb4_0900_ai_ci",
		"utf8mb4_0900_ai_ci", "utf8mb4_general_ci")
	enumVar("default_storage_engine", ScopeBoth, dynamic, "InnoDB", "InnoDB")
	enumVar("view_security_type", ScopeSession, dynamic, "DEFINER", "DEFINER", "INVOKER")
	boolVar("default_table_encryption", ScopeBoth, dynamicWithHint, int64(0))
	enumVar("default_tmp_storage_engine", ScopeBoth, dynamicWithHint, "InnoDB", "InnoDB")
	intVar("default_week_format", ScopeBoth, dynamic, 0, 7, 0)
	enumVar("delay_key_write", ScopeGlobal, dynamic, "ON", "OFF", "ON", "ALL")
	intVar("delayed_insert_limit", ScopeGlobal, dynamic, 1, math.MaxInt64, 100)
	intVar("delayed_insert_timeout", ScopeGlobal, dynamic, 1, 31536000, 300)
	intVar("delayed_queue_size", ScopeGlobal, dynamic, 1, math.MaxInt64, 1000)
	boolVar("delete_opt_to_truncate", ScopeSession, dynamic, int64(1))
	stringVar("disabled_storage_engines", ScopeGlobal, readOnly, "")
	boolVar("disconnect_on_expired_password", ScopeGlobal, readOnly, int64(1))
	intVar("div_precision_increment", ScopeBoth, dynamicWithHint, 0, 30, 4)
	boolVar("end_markers_in_json", ScopeBoth, dynamicWithHint, int64(0))
	intVar("eq_range_index_dive_limit", ScopeBoth, dynamicWithHint, 0, 4294967295, 0)
	enumVar("event_scheduler", ScopeGlobal, dynamic, "DISABLED", "ON", "OFF", "DISABLED")
	enumVar("explain_format", ScopeBoth, dynamic, "TRADITIONAL", "DEFAULT", "TRADITIONAL", "JSON", "TREE")
	boolVar("explicit_defaults_for_timestamp", ScopeBoth, dynamic, int64(1))
	doubleVar("timestamp", ScopeSession, dynamic, 0, float64(math.MaxInt64)/1e9, 0)
	stringVar("external_user", ScopeSession, readOnly, "")

	boolVar("flush", ScopeGlobal, dynamic, int64(0))
	intVar("flush_time", ScopeGlobal, dynamic, 0, 31536000, 0)
	stringVar("ft_boolean_syntax", ScopeGlobal, dynamic, "+ -><()~*:\"\"&|")
	intVar("ft_max_word_len", ScopeGlobal, readOnly, 10, 84, 84)
	intVar("ft_min_word_len", ScopeGlobal, readOnly, 1, 82, 4)
	intVar("ft_query_expansion_limit", ScopeGlobal, readOnly, 0, 1000, 20)
	stringVar("ft_stopword_file", ScopeGlobal, readOnly, "")

	boolVar("general_log", ScopeGlobal, dynamic, int64(0))
	stringVar("general_log_file", ScopeGlobal, dynamic, "host_name.log")
	intVar("generated_random_password_length", ScopeBoth, dynamic, 5, 255, 20)
	intVar("global_connection_memory_limit", ScopeGlobal, dynamic, 16777216, math.MaxInt64, math.MaxInt64)
	boolVar("global_connection_memory_tracking", ScopeBoth, dynamic, int64(0))
	intVar("group_concat_max_len", ScopeBoth, dynamicWithHint, 4, math.MaxInt64, 1024)
	stringVar("have_ssl", ScopeGlobal, readOnly, "YES")
	boolVar("have_statement_timeout", ScopeGlobal, readOnly, int64(0))
	intVar("histogram_generation_max_mem_size", ScopeBoth, dynamic, 1000000, math.MaxInt64, 1000000)
	intVar("host_cache_size", ScopeGlobal, dynamic, 0, 65536, 0)
	stringVar("hostname", ScopeGlobal, readOnly, "")

	// MySQL 8.0 declares this variable in both global and session
	// scopes, and tools like mysqldump issue
	// `SET SESSION information_schema_stats_expiry=0`.
	// Rejecting the session-scope assignment breaks mysqldump.
	intVar("information_schema_stats_expiry", ScopeBoth, dynamic, 0, 86400, 86400)
	stringVar("init_file", ScopeGlobal, readOnly, "")
	enumVar("internal_tmp_disk_storage_engine", ScopeGlobal, dynamic, "INNODB", "MYISAM", "INNODB")
	enumVar("internal_tmp_mem_storage_engine", ScopeBoth, dynamicWithHint, "TempTable", "MEMORY", "TempTable")

	intVar("join_buffer_size", ScopeBoth, dynamicWithHint, 128, 4294967168, 262144)
	boolVar("keep_files_on_create", ScopeBoth, dynamic, int64(0))
	intVar("key_buffer_size", ScopeGlobal, dynamic, 0, 4294967295, 8388608)
	intVar("key_cache_age_threshold", ScopeGlobal, dynamic, 100, 4294967295, 300)
	intVar("key_cache_block_size", ScopeGlobal, dynamic, 512, 16384, 1024)
	intVar("key_cache_division_limit", ScopeGlobal, dynamic, 1, 100, 100)

	boolVar("large_files_support", ScopeGlobal, readOnly, int64(0))
	boolVar("large_pages", ScopeGlobal, readOnly, int64(0))
	intVar("large_page_size", ScopeGlobal, readOnly, 0, 65535, 0)
	stringVar("lc_messages", ScopeBoth, dynamic, "en_US")
	stringVar("lc_messages_dir", ScopeGlobal, readOnly, "")
	stringVar("lc_time_names", ScopeBoth, dynamic, "")

	// Unconfigured 4.2 accounts have historically allowed local imports.
	boolVar("local_infile", ScopeGlobal, dynamic, int64(1))

	// Keep the default bounded so a single abandoned or slow transaction
	// cannot stall every waiter behind the same row lock for hours.
	intVar("lock_wait_timeout", ScopeBoth, dynamicWithHint, 1, 31536000, defaultLockWaitTimeoutSeconds)
	boolVar("locked_in_memory", ScopeGlobal, readOnly, int64(0))
	stringVar("log_error", ScopeGlobal, readOnly, "")
	stringVar("log_error_services", ScopeGlobal, dynamic, "log_filter_internal")
	stringVar("log_error_suppression_list", ScopeGlobal, dynamic, "")
	intVar("log_error_verbosity", ScopeGlobal, dynamic, 1, 3, 2)
	enumVar("log_output", ScopeGlobal, dynamic, "FILE", "TABLE", "FILE", "NONE")
	boolVar("log_queries_not_using_indexes", ScopeGlobal, dynamic, int64(0))
	boolVar("log_raw", ScopeGlobal, dynamic, int64(0))
	boolVar("log_slow_admin_statements", ScopeGlobal, dynamic, int64(0))
	boolVar("log_slow_extra", ScopeGlobal, dynamic, int64(0))
	boolVar("log_syslog", ScopeGlobal, dynamic, int64(1))
	stringVar("log_syslog_facility", ScopeGlobal, dynamic, "daemon")
	boolVar("log_syslog_include_pid", ScopeGlobal, dynamic, int64(1))
	stringVar("log_syslog_tag", ScopeGlobal, dynamic, "")
	enumVar("log_timestamps", ScopeGlobal, dynamic, "UTC", "UTC", "SYSTEM")
	intVar("log_throttle_queries_not_using_indexes", ScopeGlobal, dynamic, 0, 4294967295, 0)
	doubleVar("long_query_time", ScopeBoth, dynamic, 0, 31536000, 10)
	boolVar("low_priority_updates", ScopeBoth, dynamic, int64(0))
	boolVar("lower_case_file_system", ScopeGlobal, readOnly, int64(0))
	stringVar("mandatory_roles", ScopeGlobal, dynamic, "")
	intVar("max_connect_errors", ScopeGlobal, dynamic, 1, 4294967295, 100)
	intVar("max_connections", ScopeGlobal, dynamic, 1, 100000, 151)
	intVar("max_delayed_threads", ScopeBoth, dynamic, 0, 16384, 20)
	intVar("max_digest_length", ScopeGlobal, readOnly, 0, 1048576, 1024)
	uintVar("warning_count", ScopeSession, readOnly, 0, math.MaxUint64, 0)
	uintVar("error_count", ScopeSession, readOnly, 0, math.MaxUint64, 0)
	intVar("max_error_count", ScopeBoth, dynamicWithHint, 0, 65535, 1024)
	intVar("max_execution_time", ScopeBoth, dynamicWithHint, 0, 4294967295, 0)
	intVar("max_heap_table_size", ScopeBoth, dynamicWithHint, 16384, 4294966272, 16777216)
	intVar("max_insert_delayed_threads", ScopeBoth, dynamic, 0, 16384, 20)
	intVar("max_join_size", ScopeBoth, dynamicWithHint, 0, math.MaxInt64, math.MaxInt64)
	intVar("max_length_for_sort_data", ScopeBoth, dynamicWithHint, 4, 8388608, 4096)
	intVar("max_points_in_geometry", ScopeBoth, dynamicWithHint, 3, 1048576, 65536)
	intVar(maxPreparedStmtCount, ScopeGlobal, dynamic, 0, 4194304, 16382)
	intVar("max_seeks_for_key", ScopeBoth, dynamicWithHint, 1, 4294967295, 4294967295)
	intVar("max_sort_length", ScopeBoth, dynamicWithHint, 4, 8388608, 1024)
	intVar("max_sp_recursion_depth", ScopeBoth, dynamic, 0, 255, 0)
	intVar("max_user_connections", ScopeBoth, dynamic, 0, 4294967295, 0)
	intVar("max_write_lock_count", ScopeGlobal, dynamic, 1, 4294967295, 4294967295)
	stringVar("mecab_rc_file", ScopeGlobal, readOnly, "")
	intVar("metadata_locks_cache_size", ScopeGlobal, readOnly, 1, 1048576, 1024)
	intVar("metadata_locks_hash_instances", ScopeGlobal, readOnly, 1, 1024, 8)
	intVar("min_examined_row_limit", ScopeBoth, dynamic, 0, 4294967295, 0)
	stringVar("moplugin_allowed_hosts", ScopeGlobal, dynamic, "localhost")

	intVar("myisam_data_pointer_size", ScopeGlobal, dynamic, 2, 7, 6)
	intVar("myisam_max_sort_file_size", ScopeGlobal, dynamic, 0, 2146435072, 2146435072)
	intVar("myisam_mmap_size", ScopeGlobal, readOnly, 7, 4294967295, 4294967295)
	enumVar("myisam_recover_options", ScopeGlobal, readOnly, "OFF", "OFF", "DEFAULT", "BACKUP", "FORCE", "QUICK")
	intVar("myisam_repair_threads", ScopeBoth, dynamic, 1, 4294967295, 1)
	intVar("myisam_sort_buffer_size", ScopeBoth, dynamic, 4096, 4294967295, 8388608)
	enumVar("myisam_stats_method", ScopeBoth, dynamic, "nulls_unequal",
		"nulls_unequal", "nulls_equal", "nulls_ignored")
	boolVar("myisam_use_mmap", ScopeGlobal, dynamic, int64(0))
	boolVar("mysql_native_password_proxy_users", ScopeGlobal, dynamic, int64(0))
	boolVar("named_pipe", ScopeGlobal, readOnly, int64(0))
	stringVar("named_pipe_full_access_group", ScopeGlobal, readOnly, "")

	intVar("net_read_timeout", ScopeBoth, dynamic, 1, 31536000, 30)
	intVar("net_retry_count", ScopeBoth, dynamic, 1, 4294967295, 10)
	boolVar("new", ScopeBoth, dynamic, int64(0))
	intVar("ngram_token_size", ScopeGlobal, readOnly, 1, 10, 3)
	boolVar("offline_mode", ScopeGlobal, dynamic, int64(0))
	boolVar("old", ScopeGlobal, dynamic, int64(0))
	boolVar("old_alter_table", ScopeBoth, dynamic, int64(0))
	intVar("open_files_limit", ScopeGlobal, dynamic, 0, 1048576, 5000)
	stringVar("optimizer_hints", ScopeBoth, dynamic, "")

	intVar("optimizer_prune_level", ScopeBoth, dynamic, 0, 1, 1)
	intVar("optimizer_search_depth", ScopeBoth, dynamic, 0, 62, 62)
	stringVar("optimizer_trace", ScopeBoth, dynamic, "")
	stringVar("optimizer_trace_features", ScopeBoth, dynamic, "")
	intVar("optimizer_trace_limit", ScopeBoth, dynamic, 0, 2147483647, 1)
	intVar("optimizer_trace_max_mem_size", ScopeBoth, dynamic, 0, 4294967295, 1048576)
	intVar("optimizer_trace_offset", ScopeBoth, dynamic, -2147483647, 2147483647, -1)

	intVar("parser_max_mem_size", ScopeBoth, dynamic, 10000000, 4294967295, 4294967295)
	boolVar("partial_revokes", ScopeGlobal, dynamic, int64(0))
	boolVar("password_require_current", ScopeGlobal, dynamic, int64(0))
	boolVar("persisted_globals_load", ScopeGlobal, dynamic, int64(0))
	stringVar("persist_only_admin_x509_subject", ScopeGlobal, dynamic, "")
	boolVar("persist_sensitive_variables_in_plaintext", ScopeGlobal, readOnly, int64(0))
	intVar("preload_buffer_size", ScopeBoth, dynamic, 1024, 1073741824, 32768)
	boolVar("print_identified_with_as_hex", ScopeBoth, dynamic, int64(0))
	intVar("protocol_version", ScopeGlobal, readOnly, 0, 4294967295, 10)
	stringVar("proxy_user", ScopeSession, readOnly, "")
	boolVar("pseudo_replica_mode", ScopeSession, dynamic, int64(0))
	boolVar("pseudo_slave_mode", ScopeSession, dynamic, int64(0))
	intVar("pseudo_thread_id", ScopeSession, dynamic, 0, 2147483647, 2147483647)

	intVar("query_alloc_block_size", ScopeBoth, dynamic, 1024, 4294966272, 8192)
	intVar("rand_seed1", ScopeSession, dynamic, 0, 4294967295, 0)
	intVar("rand_seed2", ScopeSession, dynamic, 0, 4294967295, 0)
	intVar("range_optimizer_max_mem_size", ScopeBoth, dynamic, 0, 4294967295, 8388608)
	enumVar("rbr_exec_mode", ScopeSession, dynamic, "STRICT", "STRICT", "IDEMPOTENT")
	intVar("read_buffer_size", ScopeBoth, dynamic, 8192, 2147479552, 131072)
	boolVar("read_only", ScopeGlobal, dynamic, int64(0))
	intVar("read_rnd_buffer_size", ScopeBoth, dynamic, 1, 2147483647, 262144)
	intVar("regexp_stack_limit", ScopeGlobal, dynamic, 1, 2147483647, 8000000)
	intVar("regexp_time_limit", ScopeGlobal, dynamic, 0, 2147483647, 32)
	boolVar("require_row_format", ScopeSession, dynamic, int64(0))
	boolVar("require_secure_transport", ScopeGlobal, dynamic, int64(0))
	enumVar("resultset_metadata", ScopeSession, dynamic, "FULL", "FULL", "NONE")
	intVar("runtime_filter_limit_in", ScopeBoth, dynamic, 1, 4294967295, 10000)
	intVar("runtime_filter_limit_bloom_filter", ScopeBoth, dynamic, 1, 4294967295, 1000000)
	intVar("schema_definition_cache", ScopeGlobal, dynamic, 256, 524288, 256)
	stringVar("secure_file_priv", ScopeGlobal, readOnly, "")
	boolVar("select_into_disk_sync", ScopeBoth, dynamic, int64(0))
	intVar("select_into_disk_sync_delay", ScopeBoth, dynamic, 0, 31536000, 0)

	enumVar("session_track_gtids", ScopeSession, dynamic, "OFF", "OFF", "OWN_GTID", "ALL_GTIDS")
	boolVar("session_track_schema", ScopeBoth, dynamic, int64(1))
	boolVar("session_track_state_change", ScopeBoth, dynamic, int64(0))
	stringVar("session_track_system_variables", ScopeGlobal, readOnly, "time_zone, autocommit, character_set_client, character_set_results, character_set_connection")
	enumVar("session_track_transaction_info", ScopeSession, dynamic, "OFF", "OFF", "STATE", "CHARACTERISTICS")
	boolVar("sha256_password_auto_generate_rsa_keys", ScopeGlobal, dynamic, int64(1))
	boolVar("sha256_password_proxy_users", ScopeGlobal, dynamic, int64(0))
	boolVar("shared_memory", ScopeGlobal, dynamic, int64(0))
	stringVar("shared_memory_base_name", ScopeGlobal, readOnly, "MYSQL")
	boolVar("show_create_table_skip_secondary_engine", ScopeSession, dynamic, int64(0))
	boolVar("show_create_table_verbosity", ScopeBoth, dynamic, int64(0))
	boolVar("show_gipk_in_create_table_and_information_schema", ScopeBoth, dynamic, int64(1))
	boolVar("show_old_temporals", ScopeBoth, dynamic, int64(0))
	boolVar("skip_external_locking", ScopeBoth, dynamic, int64(1))
	boolVar("skip_name_resolve", ScopeBoth, dynamic, int64(0))
	boolVar("skip_networking", ScopeBoth, dynamic, int64(0))
	boolVar("skip_show_database", ScopeBoth, dynamic, int64(0))
	boolVar("slow_query_log", ScopeBoth, dynamic, int64(0))

	intVar("slow_launch_time", ScopeGlobal, dynamic, 0, 31536000, 2)
	stringVar("socket", ScopeGlobal, readOnly, "/tmp/mysql.sock")

	boolVar("sql_auto_is_null", ScopeBoth, dynamic, int64(0))
	boolVar("sql_big_selects", ScopeBoth, dynamic, int64(0))
	boolVar("sql_buffer_result", ScopeBoth, dynamic, int64(0))
	boolVar("sql_generate_invisible_primary_key", ScopeBoth, dynamic, int64(0))
	boolVar("sql_log_off", ScopeBoth, dynamic, int64(0))
	boolVar("sql_log_bin", ScopeBoth, dynamic, int64(0))
	boolVar("sql_notes", ScopeBoth, dynamic, int64(1))
	boolVar("sql_quote_show_create", ScopeBoth, dynamic, int64(1))
	boolVar("sql_require_primary_key", ScopeBoth, dynamic, int64(0))
	boolVar("sql_warnings", ScopeBoth, dynamic, int64(0))
	stringVar("ssl_cipher", ScopeGlobal, readOnly, "")
	boolVar("ssl_session_cache_mode", ScopeGlobal, dynamic, int64(1))
	intVar("ssl_session_cache_timeout", ScopeGlobal, dynamic, 0, 84600, 300)
	intVar("stored_program_cache", ScopeGlobal, dynamic, 16, 524288, 256)
	intVar("stored_program_definition_cache", ScopeGlobal, dynamic, 256, 524288, 256)
	boolVar("super_read_only", ScopeGlobal, dynamic, int64(0))

	intVar("table_definition_cache", ScopeGlobal, dynamic, 400, 524288, 500)
	boolVar("table_encryption_privilege_check", ScopeGlobal, dynamic, int64(0))
	intVar("table_open_cache", ScopeGlobal, dynamic, 1, 524288, 4000)
	intVar("table_open_cache_instances", ScopeGlobal, readOnly, 1, 64, 16)
	intVar("tablespace_definition_cache", ScopeGlobal, dynamic, 256, 524288, 256)
	intVar("temptable_max_mmap", ScopeGlobal, dynamic, 256, 4294967295, 1073741824)
	intVar("temptable_max_ram", ScopeGlobal, dynamic, 2097152, 4294967295, 1073741824)
	boolVar("temptable_use_mmap", ScopeGlobal, dynamic, int64(1))
	intVar("thread_cache_size", ScopeGlobal, dynamic, 0, 16384, 1)
	enumVar("thread_handling", ScopeGlobal, readOnly, "one-thread-per-connection",
		"no-threads", "one-thread-per-connection", "loaded-dynamically")
	intVar("thread_pool_algorithm", ScopeGlobal, dynamic, 0, 1, 0)
	boolVar("thread_pool_dedicated_listeners", ScopeGlobal, dynamic, int64(0))
	intVar("thread_pool_high_priority_connection", ScopeGlobal, dynamic, 0, 1, 0)
	intVar("thread_pool_max_active_query_threads", ScopeGlobal, dynamic, 0, 512, 0)
	intVar("thread_pool_max_transactions_limit", ScopeGlobal, dynamic, 0, 1000000, 0)
	intVar("thread_pool_max_unused_threads", ScopeGlobal, dynamic, 0, 4096, 0)
	intVar("thread_pool_prio_kickup_timer", ScopeGlobal, dynamic, 0, 4294967294, 1000)
	intVar("thread_pool_query_threads_per_group", ScopeGlobal, dynamic, 1, 4096, 1)
	intVar("thread_pool_size", ScopeGlobal, readOnly, 1, 512, 1)
	intVar("thread_pool_stall_limit", ScopeGlobal, dynamic, 4, 600, 6)
	intVar("thread_pool_transaction_delay", ScopeGlobal, dynamic, 0, 300000, 0)
	boolVar("transferred", ScopeSession, dynamic, int64(0))
	stringVar("tls_ciphersuites", ScopeGlobal, dynamic, "")
	stringVar("tls_version", ScopeGlobal, readOnly, "TLSv1.2,TLSv1.3")

	intVar("tmp_table_size", ScopeBoth, dynamic, 1024, 4294967294, 16777216)
	intVar("transaction_alloc_block_size", ScopeBoth, dynamic, 1024, 131072, 8192)
	intVar("transaction_prealloc_size", ScopeBoth, dynamic, 1024, 131072, 4096)
	boolVar("unique_checks", ScopeBoth, dynamic, int64(1))
	boolVar("updatable_views_with_limit", ScopeBoth, dynamic, int64(1))
	enumVar("use_secondary_engine", ScopeGlobal, readOnly, "ON", "OFF", "ON", "FORCED")
	stringVar("version_compile_machine", ScopeGlobal, readOnly, "")
	stringVar("version_compile_os", ScopeGlobal, readOnly, "")
	stringVar("version_compile_zlib", ScopeGlobal, readOnly, "")
	boolVar("windowing_use_high_precision", ScopeBoth, dynamic, int64(1))
	boolVar("xa_detach_on_prepare", ScopeBoth, dynamic, int64(1))

	stringVar("version", ScopeGlobal, readOnly, "8.0.30-MatrixOne-v1.0.0")
	stringVar("gtid_purged", ScopeGlobal, dynamic, "")

	boolVar("transaction_operator_open_log", ScopeSession, dynamic, int64(0))
	boolVar("disable_txn_trace", ScopeSession, dynamic, int64(0))
	boolVar("enable_remap_hint", ScopeBoth, dynamic, int64(0))
	boolVar(enableExplainScheduling, ScopeSession, dynamic, int64(0))

	// CNCNT and CNIDX use int32. A larger request than the number of eligible
	// workers selects the whole pool.
	intVar(queryMaxWorkers, ScopeSession, dynamicWithHint, 0, 2147483647, 0)
	boolVar(queryPoolStrict, ScopeSession, dynamicWithHint, int64(0))

	// Only SET SESSION validates rewrite rules. Allowing SET GLOBAL would
	// let an invalid rule break queries across sessions. An empty value clears them.
	stringVar("remap_rewrites", ScopeSession, dynamic, "")

	boolVar("experimental_ivf_index", ScopeBoth, dynamic, int8(0))
	intVar("ivf_threads_build", ScopeBoth, dynamic, 0, 1024, 0)
	intVar("ivf_threads_search", ScopeBoth, dynamic, 0, 1024, 0)
	boolVar("ivf_preload_entries", ScopeBoth, dynamic, int8(0))

	intVar("hive_partition_cache_ttl", ScopeBoth, dynamic, 0, 86400, 0)
	intVar("hive_partition_cache_max_entries", ScopeBoth, dynamic, 0, 1048576, 1024)
	intVar("hive_partition_cache_max_bytes", ScopeBoth, dynamic, 0, 1099511627776, 67108864)
	intVar("hive_partition_list_concurrency", ScopeBoth, dynamic, 0, 1024, 1)

	boolVar("enable_vector_prefilter_by_default", ScopeSession, dynamic, int8(0))
	boolVar("enable_vector_auto_mode_by_default", ScopeSession, dynamic, int8(0))
	boolVar("fulltext_bloom_filter_pushdown", ScopeSession, dynamic, int8(0))
	intVar("probe_limit", ScopeBoth, dynamic, 1, 80000, 5)
	doubleVar("kmeans_train_percent", ScopeBoth, dynamic, 0, 100, 10)
	intVar("kmeans_max_iteration", ScopeBoth, dynamic, 10, 500, 20)
	boolVar("disable_agg_statement", ScopeSession, dynamicWithHint, int64(0))

	boolVar("experimental_fulltext_index", ScopeBoth, dynamic, int8(0))
	boolVar("experimental_fulltext2_index", ScopeBoth, dynamic, int8(0))
	stringVar(fulltext.FulltextRelevancyAlgo, ScopeBoth, dynamic, fulltext.FulltextRelevancyAlgo_tfidf)
	stringVar(fulltext2.Fulltext2RelevancyAlgo, ScopeBoth, dynamic, fulltext2.Fulltext2RelevancyAlgo_bm25)

	boolVar("experimental_hnsw_index", ScopeBoth, dynamic, int8(0))
	intVar("hnsw_threads_build", ScopeBoth, dynamic, 0, 1024, 0)
	intVar("hnsw_threads_search", ScopeBoth, dynamic, 0, 1024, 0)
	intVar("hnsw_max_index_capacity", ScopeBoth, dynamic, 1, 5000000000, 1000000)

	boolVar("experimental_cagra_index", ScopeBoth, dynamic, int8(0))
	intVar("cagra_threads_build", ScopeBoth, dynamic, 0, 1024, 0)
	intVar("cagra_threads_search", ScopeBoth, dynamic, 0, 1024, 0)
	intVar("cagra_max_index_capacity", ScopeBoth, dynamic, 0, 5000000000, 0)
	intVar("cagra_batch_window", ScopeBoth, dynamic, 0, 5000000000, 0)
	// gpu_multi_simulation is a test-only seam: when >= 2 it makes the GPU vector
	// index present N logical GPUs (all mapped to physical device 0) so SHARDED /
	// REPLICATED distribution modes can be exercised on a single-GPU machine.
	// 0 (default) / 1 use the real device list. See pkg/vectorindex.SimulateDevices.
	intVar("gpu_multi_simulation", ScopeBoth, dynamic, 0, 8, 0)

	boolVar("experimental_ivfpq_index", ScopeBoth, dynamic, int8(0))
	intVar("ivfpq_threads_build", ScopeBoth, dynamic, 0, 1024, 0)
	intVar("ivfpq_threads_search", ScopeBoth, dynamic, 0, 1024, 0)
	intVar("ivfpq_max_index_capacity", ScopeBoth, dynamic, 0, 5000000000, 0)
	intVar("ivfpq_batch_window", ScopeBoth, dynamic, 0, 5000000000, 0)

	boolVar("validate_password", ScopeGlobal, dynamic, int64(0))
	boolVar("validate_password.check_user_name", ScopeGlobal, dynamic, int64(1))
	intVar("validate_password.changed_characters_percentage", ScopeGlobal, dynamic, 0, 100, 0)
	intVar("validate_password.policy", ScopeGlobal, dynamic, 0, 1, 0)
	intVar("validate_password.length", ScopeGlobal, dynamic, 0, 1024, 8)
	intVar("validate_password.mixed_case_count", ScopeGlobal, dynamic, 0, 128, 1)
	intVar("validate_password.number_count", ScopeGlobal, dynamic, 0, 128, 1)
	intVar("validate_password.special_char_count", ScopeGlobal, dynamic, 0, 128, 1)
	intVar("default_password_lifetime", ScopeGlobal, dynamic, 0, 65535, 0)
	intVar("password_history", ScopeGlobal, dynamic, 0, 4294967295, 0)
	intVar("password_reuse_interval", ScopeGlobal, dynamic, 0, 4294967295, 0)
	intVar("connection_control_failed_connections_threshold", ScopeGlobal, dynamic, 0, 4294967295, 3)
	intVar("connection_control_max_connection_delay", ScopeGlobal, dynamic, 0, 2147483647, 0)
	boolVar("validnode_checking", ScopeGlobal, dynamic, int64(0))
	stringVar("invited_nodes", ScopeGlobal, dynamic, "*")
	intVar("profiling_history_size", ScopeBoth, dynamic, 0, 100, 15)

	stringVar("optimizer_switch", ScopeBoth, dynamic,
		"index_merge=on,index_merge_union=on,index_merge_sort_union=on,"+
			"index_merge_intersection=on,engine_condition_pushdown=on,index_condition_pushdown=on,"+
			"mrr=on,mrr_cost_based=on,block_nested_loop=on,batched_key_access=off,materialization=on,"+
			"semijoin=on,loosescan=on,firstmatch=on,duplicateweedout=on,"+
			"subquery_materialization_cost_based=on,use_index_extensions=on,"+
			"condition_fanout_filter=on,derived_merge=on,use_invisible_indexes=off,skip_scan=on,"+
			"hash_join=on,subquery_to_derived=off,prefer_ordering_index=on,hypergraph_optimizer=off,"+
			"derived_condition_pushdown=on,hash_set_operations=on")
	stringVar("mo_table_stats.force_update", ScopeSession, dynamic, "")
	stringVar("mo_table_stats.use_old_impl", ScopeSession, dynamic, "")
	stringVar("mo_table_stats.reset_update_time", ScopeSession, dynamic, "")

	intVar("agg_spill_mem", ScopeBoth, dynamic, 0, common.TiB, 0)

	// The build tag determines the default. Sessions can override it for
	// vector operations via SET gpu_mode.
	boolVar("gpu_mode", ScopeSession, dynamic, gpumode.GpuModeDefaultInt8())

	intVar("join_spill_mem", ScopeBoth, dynamic, 0, common.TiB, 0)
	intVar("sort_spill_mem", ScopeBoth, dynamic, 0, common.TiB, 0)
	intVar("max_dop", ScopeBoth, dynamic, 0, math.MaxInt32, 0)
	stringVar("sidecar_url", ScopeBoth, dynamic, "")

	register("innodb_lock_wait_timeout", defs["lock_wait_timeout"])
	return defs
}

func updateTimeZone(ctx context.Context, sess *Session, sv *SystemVariables, name string, val interface{}) error {
	zone, loc, err := resolveTimeZone(ctx, val)
	if err != nil {
		return err
	}
	sv.Set(name, zone)
	sess.SetTimeZone(loc)
	return nil
}

// Resolve without changing the caller. Global assignments must be validated
// before the catalog write and must not change the issuing session's clock.
func resolveTimeZone(ctx context.Context, value any) (string, *time.Location, error) {
	tzStr, ok := value.(string)
	if !ok || strings.TrimSpace(tzStr) == "" {
		return "", nil, moerr.NewWrongDatetimeSpec(ctx, fmt.Sprint(value))
	}
	tzStr = strings.TrimSpace(tzStr)
	switch {
	case strings.EqualFold(tzStr, "system"):
		return "SYSTEM", time.Local, nil
	case strings.EqualFold(tzStr, "utc"):
		return "UTC", time.UTC, nil
	case tzStr[0] == '-' || tzStr[0] == '+':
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
			minute = -minute
		}
		if minute <= -14*60 || minute > 14*60 {
			return "", nil, moerr.NewWrongDatetimeSpec(ctx, tzStr)
		}
		return tzStr, time.FixedZone("FixedZone", minute*60), nil
	default:
		// IANA names are case-sensitive.
		loc, err := time.LoadLocation(tzStr)
		if err != nil {
			return "", nil, moerr.NewWrongDatetimeSpec(ctx, tzStr)
		}
		return tzStr, loc, nil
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
	Type  types.Type
}

// userVariableValueType describes the SQL value at assignment. In particular,
// a variable read through a query must not become text merely because it was
// materialized by an operator.
func userVariableValueType(value any, kind vector.PrepareParamKind, isBin bool, resultType types.Type) types.Type {
	if value == nil && kind == vector.PrepareParamNone && resultType.Oid == types.T_any && !isBin {
		return types.Type{}
	}
	if isBin || kind == vector.PrepareParamBinaryString {
		return types.T_varbinary.ToType()
	}
	switch kind {
	case vector.PrepareParamInteger:
		switch resultType.Oid {
		case types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64, types.T_bit:
			return types.T_uint64.ToType()
		case types.T_int8, types.T_int16, types.T_int32, types.T_int64, types.T_year:
			return types.T_int64.ToType()
		}
		if _, err := strconv.ParseInt(fmt.Sprint(value), 10, 64); err != nil {
			return types.T_uint64.ToType()
		}
		return types.T_int64.ToType()
	case vector.PrepareParamFloat32:
		return types.T_float32.ToType()
	case vector.PrepareParamFloat:
		return types.T_float64.ToType()
	case vector.PrepareParamDecimal:
		if resultType.Oid == types.T_decimal64 || resultType.Oid == types.T_decimal128 || resultType.Oid == types.T_decimal256 {
			return resultType
		}
		text := fmt.Sprint(value)
		scale := int32(0)
		if point := strings.IndexByte(text, '.'); point >= 0 {
			scale = int32(len(text) - point - 1)
		}
		digits := len(text)
		if strings.HasPrefix(text, "-") || strings.HasPrefix(text, "+") {
			digits--
		}
		if strings.Contains(text, ".") {
			digits--
		}
		if digits > 38 {
			return types.New(types.T_decimal256, 76, scale)
		}
		return types.New(types.T_decimal128, 38, scale)
	case vector.PrepareParamBoolean:
		return types.T_bool.ToType()
	default:
		return types.T_text.ToType()
	}
}

func prepareParamKindFromType(oid types.T) vector.PrepareParamKind {
	switch oid {
	case types.T_bit, types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_year:
		return vector.PrepareParamInteger
	case types.T_float32:
		return vector.PrepareParamFloat32
	case types.T_float64:
		return vector.PrepareParamFloat
	case types.T_decimal64, types.T_decimal128, types.T_decimal256:
		return vector.PrepareParamDecimal
	case types.T_bool:
		return vector.PrepareParamBoolean
	case types.T_binary, types.T_varbinary, types.T_blob:
		return vector.PrepareParamBinaryString
	default:
		return vector.PrepareParamNone
	}
}

func prepareParamKindFromValue(value any) vector.PrepareParamKind {
	switch value.(type) {
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, types.MoYear:
		return vector.PrepareParamInteger
	case float32:
		return vector.PrepareParamFloat32
	case float64:
		return vector.PrepareParamFloat
	case types.Decimal64, types.Decimal128, types.Decimal256:
		return vector.PrepareParamDecimal
	case bool:
		return vector.PrepareParamBoolean
	default:
		return vector.PrepareParamNone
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
