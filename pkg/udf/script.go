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

package udf

import (
	"crypto/sha256"
	"encoding/hex"
	"io"
	"math"
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/udf/udferr"
	"github.com/matrixorigin/matrixone/pkg/util/errutil"
	"github.com/matrixorigin/matrixone/pkg/util/json"
)

// The catalog body of a script function (Starlark, jq) is JSON. These are
// the parts every script language shares.

// ReturnValue is one value of a function declared RETURNS (t1, ..., tN).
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

// ValidateReturnValues checks the values a body declares: none for a
// single-value function, else at least two, all named or none, names unique,
// each of a type supported allows.
func ValidateReturnValues(values []ReturnValue, supported func(types.T) bool, label string) error {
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

// DecodeStrictJSON decodes the one JSON value in raw into v, rejecting
// unknown fields and trailing values: a catalog body is what runs.
func DecodeStrictJSON(raw string, v any, what string) error {
	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(v); err != nil {
		return errutil.Wrapf(err, "UNSUPPORTED_ROUTINE_VERSION: %s routine body is malformed", what)
	}
	var extra json.RawMessage
	if err := decoder.Decode(&extra); err != io.EOF {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: %s routine body contains more than one JSON value", what)
	}
	return nil
}

// RoutineFingerprint hashes a revision's catalog body, stored argument types
// and return type under a per-language domain.
func RoutineFingerprint(domain string, schemaVersion int, body, argTypes, returnType string) (string, error) {
	if returnType == "" {
		return "", udferr.Newf("routine definition is incomplete")
	}
	encoded, err := json.Marshal(struct {
		SchemaVersion int    `json:"schema_version"`
		Body          string `json:"body"`
		ArgTypes      string `json:"arg_types"`
		ReturnType    string `json:"return_type"`
	}{
		SchemaVersion: schemaVersion,
		Body:          body,
		ArgTypes:      argTypes,
		ReturnType:    returnType,
	})
	if err != nil {
		return "", errutil.Wrapf(err, "marshal routine definition")
	}
	digest := sha256.New()
	digest.Write([]byte(domain + "\x00"))
	digest.Write(encoded)
	return hex.EncodeToString(digest.Sum(nil)), nil
}

// FloatInRange reports whether f is a finite value within max. A script's
// integer may exceed every float (it converts to infinity), and a script can
// compute infinity or NaN; SQL FLOAT and DOUBLE hold neither.
func FloatInRange(f, max float64) bool {
	return !math.IsNaN(f) && math.Abs(f) <= max
}

// ModeVector is the catalog value of MODE VECTOR in a script body; a body
// without a mode is SCALAR.
const ModeVector = "VECTOR"

// ScriptTypeSupported reports whether a script function may take or return
// a value of type t. jq also exchanges JSON.
func ScriptTypeSupported(t types.T) bool {
	// typeswitch:partial script functions exchange bool, integer, float and character-string values only.
	switch t {
	case types.T_bool,
		types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_float32, types.T_float64,
		types.T_char, types.T_varchar, types.T_text:
		return true
	}
	return false
}

// CheckScriptTypes rejects a declaration of a script language, label, whose
// argument or return type it cannot exchange.
func CheckScriptTypes(label string, supported func(types.T) bool, args, returns []types.Type) error {
	for i, arg := range args {
		if !supported(arg.Oid) {
			return moerr.NewNotSupportedNoCtxf("%s function argument %d of type %s", label, i+1, arg.String())
		}
	}
	for _, ret := range returns {
		if !supported(ret.Oid) {
			return moerr.NewNotSupportedNoCtxf("%s function return type %s", label, ret.String())
		}
	}
	return nil
}

// ScriptColumn is the column a MODE VECTOR script function receives for
// argument v: rows values in dst's backing array (grown when short), null
// for a NULL row. newReader converts row i of a vector of v's type. A CONST
// argument is converted once, and a DICT one once per dictionary entry, into
// the tail of the same backing array, cleared after use.
func ScriptColumn[T any](v *vector.Vector, rows int, null T, newReader func(*vector.Vector) (func(uint64) (T, error), error), dst []T) ([]T, error) {
	dst = slices.Grow(dst[:0], rows)[:rows]
	fill := func(x T) []T {
		for i := range dst {
			dst[i] = x
		}
		return dst
	}
	if v.IsConstNull() {
		return fill(null), nil
	}
	if v.IsDict() {
		var view vector.Vector
		v.DictEntries(&view)
		read, err := newReader(&view)
		if err != nil {
			return nil, err
		}
		buf := slices.Grow(dst, view.Length())[:rows+view.Length()]
		dst, entries := buf[:rows], buf[rows:]
		defer clear(entries)
		for i := range entries {
			if entries[i], err = read(uint64(i)); err != nil {
				return nil, err
			}
		}
		for i, code := range v.DictCodes()[:rows] {
			if code == vector.DictNullCode {
				dst[i] = null
			} else {
				dst[i] = entries[code]
			}
		}
		return dst, nil
	}
	read, err := newReader(v)
	if err != nil {
		return nil, err
	}
	if v.IsConst() {
		x, err := read(0)
		if err != nil {
			return nil, err
		}
		return fill(x), nil
	}
	for i := range dst {
		if dst[i], err = read(uint64(i)); err != nil {
			return nil, err
		}
	}
	return dst, nil
}
