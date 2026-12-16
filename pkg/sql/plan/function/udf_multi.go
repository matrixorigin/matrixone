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

package function

import (
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/udf"
	"github.com/matrixorigin/matrixone/pkg/udf/udferr"
	"github.com/matrixorigin/matrixone/pkg/util/json"
)

// A function declared RETURNS (t1, ..., tN) returns N values per call. Its
// catalog rettype is the marker TUPLE(N); the values themselves, with their
// exact types and optional names, are part of the routine body, so every
// revision, fingerprint, clone and restore carries them with the body.

const multiReturnTypePrefix = "TUPLE("

// ReturnValue is one value of a multi-value function.
type ReturnValue struct {
	Name    string  `json:"name,omitempty"`
	Oid     types.T `json:"oid"`
	Width   int32   `json:"width,omitempty"`
	Scale   int32   `json:"scale,omitempty"`
	Charset uint8   `json:"charset,omitempty"`
}

// NewReturnValue is a value of type t, named name (empty when unnamed).
func NewReturnValue(name string, t types.Type) ReturnValue {
	return ReturnValue{Name: name, Oid: t.Oid, Width: t.Width, Scale: t.Scale, Charset: t.Charset}
}

func (v ReturnValue) Type() types.Type {
	return types.NewWithCharset(v.Oid, v.Width, v.Scale, v.Charset)
}

// MultiReturnTypeName is the catalog rettype of a function that returns n
// values.
func MultiReturnTypeName(n int) string {
	return multiReturnTypePrefix + strconv.Itoa(n) + ")"
}

// MultiReturnCount reports whether retType is the catalog rettype of a
// multi-value function, and its number of values.
func MultiReturnCount(retType string) (int, bool) {
	digits, ok := strings.CutPrefix(retType, multiReturnTypePrefix)
	if !ok {
		return 0, false
	}
	digits, ok = strings.CutSuffix(digits, ")")
	if !ok {
		return 0, false
	}
	n, err := strconv.Atoi(digits)
	if err != nil || n < 2 {
		return 0, false
	}
	return n, true
}

// validateReturnValues checks the values a body declares: none for a
// single-value function, else at least two, all named or none, names unique.
func validateReturnValues(values []ReturnValue, supported func(types.T) bool, label string) error {
	if len(values) == 0 {
		return nil
	}
	if len(values) < 2 {
		return udferr.Newf("%s function returns %d values; a multi-value function returns at least two", label, len(values))
	}
	named := values[0].Name != ""
	for i, v := range values {
		if (v.Name != "") != named {
			return udferr.Newf("%s function must name every returned value or none", label)
		}
		for _, earlier := range values[:i] {
			if named && strings.EqualFold(earlier.Name, v.Name) {
				return udferr.Newf("%s function names returned value %s twice", label, v.Name)
			}
		}
		if !supported(v.Oid) {
			return udferr.Newf("%s function cannot return %s", label, v.Type().String())
		}
	}
	return nil
}

// IsMultiValue reports whether u returns several values per call.
func (u *Udf) IsMultiValue() bool {
	_, ok := MultiReturnCount(u.RetType)
	return ok
}

// ReturnValues is the values a multi-value function returns, nil for a
// single-value function.
func (u *Udf) ReturnValues() ([]ReturnValue, error) {
	n, ok := MultiReturnCount(u.RetType)
	if !ok {
		return nil, nil
	}
	var values []ReturnValue
	switch strings.ToLower(u.Language) {
	case udf.LanguageStarlark:
		body, err := DecodeStarlarkRoutineBody(u.Body)
		if err != nil {
			return nil, err
		}
		values = body.Returns
	case udf.LanguageJq:
		body, err := DecodeJqRoutineBody(u.Body)
		if err != nil {
			return nil, err
		}
		values = body.Returns
	case string(tree.SQL):
		values = u.SQLReturns
	case udf.LanguagePython:
		if u.PythonReturnValues != nil {
			values = u.PythonReturnValues
			break
		}
		body, err := DecodePythonRoutineBody(u.Body)
		if err != nil {
			return nil, err
		}
		values = body.ReturnValues()
	default:
		return nil, moerr.NewNotSupportedNoCtxf("%s function returning several values", u.Language)
	}
	if len(values) != n {
		return nil, udferr.Newf("function body returns %d values, its catalog entry %d", len(values), n)
	}
	return values, nil
}

// SelectReturnValue resolves f(x).k (index, 1-based) or f(x).name among
// values to a 0-based position.
func SelectReturnValue(function string, values []ReturnValue, index int64, name string) (int, error) {
	if name == "" {
		if index < 1 || index > int64(len(values)) {
			return 0, moerr.NewInvalidInputNoCtxf("%s returns %d values; value %d does not exist", function, len(values), index)
		}
		return int(index - 1), nil
	}
	names := make([]string, 0, len(values))
	for i, v := range values {
		if v.Name == "" {
			return 0, moerr.NewInvalidInputNoCtxf("%s does not name its values; use %s(...).k with k from 1 to %d", function, function, len(values))
		}
		if strings.EqualFold(v.Name, name) {
			return i, nil
		}
		names = append(names, v.Name)
	}
	return 0, moerr.NewInvalidInputNoCtxf("%s has no value named %s; its values are %s", function, name, strings.Join(names, ", "))
}

// A SQL body is SQL text, behind optional policy markers. The values of a
// multi-value SQL function wrap them as the outermost marker:
// {mo_sql_udf_returns_v1:<json>}\n. Compact JSON has no raw newline, so the
// first newline ends the marker.
const sqlUdfReturnsHeader = "{mo_sql_udf_returns_v1:"

// EncodeSQLReturnsBody wraps the catalog body of a SQL function with the
// values it returns.
func EncodeSQLReturnsBody(body string, values []ReturnValue) (string, error) {
	if err := validateReturnValues(values, func(types.T) bool { return true }, "SQL"); err != nil {
		return "", err
	}
	encoded, err := json.Marshal(values)
	if err != nil {
		return "", err
	}
	return sqlUdfReturnsHeader + string(encoded) + "}\n" + body, nil
}

// cutSQLReturnsHeader splits the values marker from a SQL catalog body.
func cutSQLReturnsHeader(body string) (rest, header string) {
	after, ok := strings.CutPrefix(body, sqlUdfReturnsHeader)
	if !ok {
		return body, ""
	}
	end := strings.IndexByte(after, '\n')
	if end < 0 {
		return body, ""
	}
	return after[end+1:], after[:end]
}

// DecodeSQLReturns is the values a SQL catalog body carries, nil for a
// single-value function.
func DecodeSQLReturns(body string) ([]ReturnValue, error) {
	_, header := cutSQLReturnsHeader(body)
	if header == "" {
		return nil, nil
	}
	encoded, ok := strings.CutSuffix(header, "}")
	var values []ReturnValue
	if !ok || json.Unmarshal([]byte(encoded), &values) != nil {
		return nil, udferr.Newf("SQL function body has a malformed list of returned values")
	}
	if err := validateReturnValues(values, func(types.T) bool { return true }, "SQL"); err != nil {
		return nil, err
	}
	return values, nil
}

// WithSQLReturnsOf wraps body with the values marker of original, if any:
// a rewrite of a SQL body keeps the values it returns.
func WithSQLReturnsOf(original, body string) string {
	_, header := cutSQLReturnsHeader(original)
	if header == "" {
		return body
	}
	return sqlUdfReturnsHeader + header + "\n" + body
}
