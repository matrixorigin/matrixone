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

// Package native runs native functions: CREATE FUNCTION ... LANGUAGE C (C
// source the CN compiles with the XCall SDK's JIT) and LANGUAGE LIB (a
// function of a shared library under [xcall] c-lib-dir), on the XCall native
// runtime (docs/rfcs/20261215_xcall_remote_runtime.md, section 9).
//
// A SCALAR handler takes and returns plain C values, one row per call: a
// generated wrapper loops over the batch. A VECTOR handler is an XCall
// function, called once per batch on the XCVectors themselves.
package native

import (
	"encoding/json"
	"strings"
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/udf"
	"github.com/matrixorigin/matrixone/pkg/udf/udferr"
	"github.com/matrixorigin/matrixone/pkg/util/errutil"
)

// Body is the catalog body of a C or LIB function.
type Body struct {
	DefinitionSchemaVersion int `json:"definition_schema_version"`
	// Handler is the function's C symbol.
	Handler string `json:"handler"`
	// Source is the C source of a C function, the library path (relative to
	// c-lib-dir) of a LIB one.
	Source string `json:"source"`
	// Returns lists the values of a function declared RETURNS (t1, ..., tN).
	Returns []udf.ReturnValue `json:"returns,omitempty"`
	// Return is the type of a single-value function in full: the catalog's
	// return type names it without its width, and a vector's dimension is
	// part of the handler's ABI.
	Return *udf.ReturnValue `json:"return,omitempty"`
	// Mode is udf.ModeVector for MODE VECTOR, empty for SCALAR.
	Mode string `json:"mode,omitempty"`
	// NullPolicy is udf.NullReturnNull for RETURNS NULL ON NULL INPUT, empty
	// for the default, CALLED ON NULL INPUT.
	NullPolicy string `json:"null_policy,omitempty"`
}

// schemaVersion is the definition schema of language's bodies.
func schemaVersion(language string) int {
	if language == udf.LanguageLib {
		return udf.LibDefinitionSchemaVersion
	}
	return udf.CDefinitionSchemaVersion
}

func label(language string) string {
	if language == udf.LanguageLib {
		return "LIB"
	}
	return "C"
}

// NewBody returns the body of a function of language (udf.LanguageC or
// udf.LanguageLib).
func NewBody(language, handler, source string) Body {
	return Body{DefinitionSchemaVersion: schemaVersion(language), Handler: handler, Source: source}
}

// Vector reports whether the function is MODE VECTOR.
func (body Body) Vector() bool { return body.Mode == udf.ModeVector }

// Strict reports whether the function is RETURNS NULL ON NULL INPUT.
func (body Body) Strict() bool { return body.NullPolicy == udf.NullReturnNull }

// Validate checks body as a body of language.
func (body Body) Validate(language string) error {
	l := label(language)
	if body.DefinitionSchemaVersion != schemaVersion(language) {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: %s definition schema %d is not supported", l, body.DefinitionSchemaVersion)
	}
	if !isCIdentifier(body.Handler) {
		return udferr.Newf("%s handler %q is not a C identifier", l, body.Handler)
	}
	if strings.HasPrefix(body.Handler, reservedPrefix) {
		return udferr.Newf("%s handler %q uses the reserved prefix %s", l, body.Handler, reservedPrefix)
	}
	if strings.TrimSpace(body.Source) == "" {
		return udferr.Newf("%s function body is empty", l)
	}
	if !utf8.ValidString(body.Source) || strings.IndexByte(body.Source, 0) >= 0 {
		return udferr.Newf("%s function body is not valid UTF-8 text", l)
	}
	if body.Mode != "" && body.Mode != udf.ModeVector {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: %s routine body has mode %q", l, body.Mode)
	}
	if body.NullPolicy != "" && body.NullPolicy != udf.NullReturnNull {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: %s routine body has NULL policy %q", l, body.NullPolicy)
	}
	supported := func(t types.T) bool { return TypeSupported(t, body.Vector()) }
	if body.Return != nil {
		if len(body.Returns) > 0 || body.Return.Name != "" || !supported(body.Return.Oid) {
			return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: %s routine body has an invalid return type", l)
		}
	}
	return udf.ValidateReturnValues(body.Returns, supported, l)
}

// ReturnType is the declared type of a single-value function, false when
// the body does not hold it.
func (body Body) ReturnType() (types.Type, bool) {
	if body.Return == nil {
		return types.Type{}, false
	}
	return body.Return.Type(), true
}

// reservedPrefix starts the names of the generated code.
const reservedPrefix = "xc__"

func isCIdentifier(name string) bool {
	// libtcc keeps symbol names, an underscore and a _init or _free suffix
	// included, in 256 bytes
	if name == "" || len(name) > 200 {
		return false
	}
	for i, r := range name {
		letter := r == '_' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z'
		if !letter && (i == 0 || r < '0' || r > '9') {
			return false
		}
	}
	return true
}

// EncodeBody returns the catalog form of body.
func EncodeBody(language string, body Body) (string, error) {
	if err := body.Validate(language); err != nil {
		return "", err
	}
	encoded, err := json.Marshal(body)
	if err != nil {
		return "", errutil.Wrapf(err, "marshal %s routine body", label(language))
	}
	if len(encoded) > types.MaxStringSize {
		return "", udferr.Newf("%s function body exceeds the %d-byte catalog limit", label(language), types.MaxStringSize)
	}
	return string(encoded), nil
}

// DecodeBody decodes the catalog body of a function of language. Unknown
// fields and trailing values are rejected: the catalog body is what runs.
func DecodeBody(language, raw string) (Body, error) {
	var body Body
	if err := udf.DecodeStrictJSON(raw, &body, label(language)); err != nil {
		return Body{}, err
	}
	if err := body.Validate(language); err != nil {
		return Body{}, err
	}
	return body, nil
}

// Fingerprint is the integrity key of a revision of a function of language:
// its catalog body, stored argument types and return type, under a domain of
// the language's own. A LIB function's key covers the library's path, not
// its content.
func Fingerprint(language, body, argTypes, returnType string) (string, error) {
	if _, err := DecodeBody(language, body); err != nil {
		return "", err
	}
	return udf.RoutineFingerprint("matrixone-"+language+"-udf-definition", schemaVersion(language), body, argTypes, returnType)
}

// scalarCTypes are the C types of the values a SCALAR handler exchanges.
// typeswitch:partial C has no bf16, float16, float8 or float4 scalar type
var scalarCTypes = map[types.T]string{
	types.T_bool:    "bool",
	types.T_int8:    "int8_t",
	types.T_int16:   "int16_t",
	types.T_int32:   "int32_t",
	types.T_int64:   "int64_t",
	types.T_uint8:   "uint8_t",
	types.T_uint16:  "uint16_t",
	types.T_uint32:  "uint32_t",
	types.T_uint64:  "uint64_t",
	types.T_float32: "float",
	types.T_float64: "double",
}

// vectorOnlyTypes are the types a VECTOR handler exchanges besides the
// script languages' (pkg/udf.ScriptTypeSupported): vectors and byte strings,
// which it reads and writes through the SDK.
// typeswitch:partial a VECTOR function takes only vecf32 and vecf64 vectors
var vectorOnlyTypes = map[types.T]bool{
	types.T_array_float32: true,
	types.T_array_float64: true,
	types.T_binary:        true,
	types.T_varbinary:     true,
	types.T_blob:          true,
}

// TypeSupported reports whether a function may take or return a value of
// type t: a SCALAR one, a bool, integer or float, which are C values; a
// VECTOR one, also a character or byte string or a vector.
func TypeSupported(t types.T, vector bool) bool {
	if vector {
		return udf.ScriptTypeSupported(t) || vectorOnlyTypes[t]
	}
	_, ok := scalarCTypes[t]
	return ok
}

// CheckTypes rejects a declaration with a type the mode cannot exchange, and
// a SCALAR one that returns several values.
func CheckTypes(language string, vector bool, args, returns []types.Type) error {
	l := label(language)
	if len(returns) == 0 {
		return udferr.Newf("a %s function returns a value", l)
	}
	if !vector && len(returns) > 1 {
		return udferr.Newf("a %s function returning several values needs MODE VECTOR", l)
	}
	if !vector && len(args) > maxScalarArgs {
		return udferr.Newf("a SCALAR %s function takes at most %d arguments", l, maxScalarArgs)
	}
	return udf.CheckScriptTypes(l, func(t types.T) bool { return TypeSupported(t, vector) }, args, returns)
}
