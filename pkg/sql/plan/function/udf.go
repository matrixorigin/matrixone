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

package function

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"reflect"
	"strings"
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/udf"
	nativeudf "github.com/matrixorigin/matrixone/pkg/udf/native"
	pythonudf "github.com/matrixorigin/matrixone/pkg/udf/python"
	"github.com/matrixorigin/matrixone/pkg/udf/udferr"
	"github.com/matrixorigin/matrixone/pkg/util/errutil"
	"github.com/matrixorigin/matrixone/pkg/util/json"
)

type Udf struct {
	Body         string `json:"body"`
	Language     string `json:"language"`
	RetType      string `json:"rettype"`
	Args         []*Arg `json:"args"`
	Db           string `json:"db"`
	ModifiedTime string `json:"modified_time"`
	// FunctionID and Revision are resolved from the shared catalog. They are
	// part of the executable identity; the planner must never re-resolve a
	// Python routine by name or latest revision at execution time.
	FunctionID           int64  `json:"function_id,omitempty"`
	AccountID            uint64 `json:"account_id,omitempty"`
	DatabaseID           uint64 `json:"database_id,omitempty"`
	Revision             uint64 `json:"revision,omitempty"`
	NamespaceFingerprint string `json:"namespace_fingerprint,omitempty"`
	NamespaceVersion     uint64 `json:"namespace_version,omitempty"`
	// SQL revisions use the same immutable identity envelope as Python. These
	// fields are empty for legacy SQL rows, which intentionally remain on the
	// historical text-expansion path until they are explicitly replaced.
	DefinitionFingerprint           string  `json:"definition_fingerprint,omitempty"`
	SemanticDefinitionSchemaVersion int     `json:"semantic_definition_schema_version,omitempty"`
	Volatility                      string  `json:"volatility,omitempty"`
	NullPolicy                      string  `json:"null_policy,omitempty"`
	SQLMode                         *string `json:"-"`
	// ReturnDescriptor is the catalog return_descriptor. For a RETURNS TABLE
	// function (RetType TABLE(K)) it lists the output columns.
	ReturnDescriptor string       `json:"-"`
	LegacyPower      bool         `json:"-"`
	RadixMagnitude   bool         `json:"-"`
	ExactJSONDecimal bool         `json:"-"`
	ArgsType         []types.Type `json:"-"`
	// PythonArgTypes and PythonReturnType preserve the exact SQL declaration
	// for Python's Arrow contract. The legacy catalog's args/rettype columns
	// intentionally keep only logical type names, which is insufficient for
	// width and scale validation.
	PythonArgTypes   []PythonTypeDescriptor `json:"-"`
	PythonReturnType *PythonTypeDescriptor  `json:"-"`
	// PythonReturnValues is the values of a multi-value Python routine.
	PythonReturnValues []ReturnValue `json:"-"`
	// SQLReturns is the values of a multi-value SQL function, read from its
	// catalog body by SetCatalogBody.
	SQLReturns []ReturnValue `json:"-"`
	// NativeReturnType is the declared return type of a single-value C or
	// LIB function, in full, read from its catalog body by SetCatalogBody:
	// the catalog's return type names it without its width.
	NativeReturnType *types.Type `json:"-"`
}

// SetCatalogBody sets the executable body of u from its catalog form raw,
// with the policies and, for a multi-value SQL function, the values the
// catalog form carries.
func (u *Udf) SetCatalogBody(raw string) error {
	if u.Language == string(tree.SQL) {
		values, err := DecodeSQLReturns(raw)
		if err != nil {
			return err
		}
		u.SQLReturns = values
	}
	u.NativeReturnType = nil
	if u.Language == udf.LanguageC || u.Language == udf.LanguageLib {
		body, err := nativeudf.DecodeBody(u.Language, raw)
		if err != nil {
			return err
		}
		if typ, ok := body.ReturnType(); ok {
			u.NativeReturnType = &typ
		}
	}
	u.Body, u.LegacyPower, u.RadixMagnitude, u.ExactJSONDecimal = DecodeUdfCatalogBodyPolicy(u.Language, raw)
	return nil
}

// This header cannot start a valid SQL expression or SELECT. Mark only new
// authoring; catalog copies and restores must retain the original body format.
const sqlUdfPowerNullHeader = "{mo_sql_udf_pow_null_v1}\n"

func EncodeSQLUdfBody(body string) string {
	return sqlUdfPowerNullHeader + body
}

// The radix marker is independent of POW, and also applies to saved SQL
// procedure text. Neither marker can be confused with executable SQL.
const sqlRadixMagnitudeHeader = "{mo_sql_radix_magnitude_v1}\n"

// The JSON-to-DECIMAL marker is independent of POW and radix, and applies to
// both SQL UDFs and SQL procedures. Unmarked catalog text retains the released
// float-backed conversion policy.
const sqlExactJSONDecimalHeader = "{mo_sql_exact_json_decimal_v1}\n"

func EncodeSQLRadixBody(body string, magnitude bool) string {
	if magnitude {
		return sqlRadixMagnitudeHeader + body
	}
	return body
}

func DecodeSQLRadixBody(body string) (string, bool) {
	return strings.CutPrefix(body, sqlRadixMagnitudeHeader)
}

func EncodeSQLJSONDecimalBody(body string, exact bool) string {
	if exact {
		return sqlExactJSONDecimalHeader + body
	}
	return body
}

func DecodeSQLJSONDecimalBody(body string) (string, bool) {
	return strings.CutPrefix(body, sqlExactJSONDecimalHeader)
}

// DecodeSQLProcedurePolicy strips routine policy headers from a SQL procedure
// body in any order, accepting each marker at most once.
func DecodeSQLProcedurePolicy(body string) (sql string, radixMagnitude, exactJSONDecimal bool) {
	for {
		if !exactJSONDecimal {
			if rest, ok := DecodeSQLJSONDecimalBody(body); ok {
				body, exactJSONDecimal = rest, true
				continue
			}
		}
		if !radixMagnitude {
			if rest, ok := DecodeSQLRadixBody(body); ok {
				body, radixMagnitude = rest, true
				continue
			}
		}
		return body, radixMagnitude, exactJSONDecimal
	}
}

// DecodeSQLUdfBodyPolicy returns the SQL body and its three independent
// authoring policies. Multi-value return metadata, when present, is outermost.
func DecodeSQLUdfBodyPolicy(body string) (sql string, nullOnNonFinite, magnitude, exactJSONDecimal bool) {
	body, _ = cutSQLReturnsHeader(body)
	body, magnitude, exactJSONDecimal = DecodeSQLProcedurePolicy(body)
	sql, nullOnNonFinite = strings.CutPrefix(body, sqlUdfPowerNullHeader)
	return
}

// DecodeSQLUdfBodyWithRadix returns the SQL and its POW and radix policies.
func DecodeSQLUdfBodyWithRadix(body string) (sql string, nullOnNonFinite, magnitude bool) {
	sql, nullOnNonFinite, magnitude, _ = DecodeSQLUdfBodyPolicy(body)
	return
}

func DecodeSQLUdfBody(body string) (string, bool) {
	sql, nullOnNonFinite, _, _ := DecodeSQLUdfBodyPolicy(body)
	return sql, nullOnNonFinite
}

// DecodeUdfCatalogBodyPolicy leaves non-SQL bodies opaque.
func DecodeUdfCatalogBodyPolicy(language, body string) (string, bool, bool, bool) {
	if language != string(tree.SQL) {
		return body, false, false, false
	}
	sql, nullOnNonFinite, magnitude, exactJSONDecimal := DecodeSQLUdfBodyPolicy(body)
	return sql, !nullOnNonFinite, magnitude, exactJSONDecimal
}

// DecodeUdfCatalogBodyWithRadix leaves non-SQL bodies opaque.
func DecodeUdfCatalogBodyWithRadix(language, body string) (string, bool, bool) {
	sql, legacyPower, magnitude, _ := DecodeUdfCatalogBodyPolicy(language, body)
	return sql, legacyPower, magnitude
}

func DecodeUdfCatalogBody(language, body string) (string, bool) {
	sql, legacyPower, _, _ := DecodeUdfCatalogBodyPolicy(language, body)
	return sql, legacyPower
}

// ParseSQLUdfBody parses either a complete query or a scalar expression.
// A standalone query owns its set operators and outer clauses. A parenthesized
// subquery can also be part of a larger expression, so only the parser can
// decide whether leading parentheses start a complete query. queryBody remains
// true on errors following an unambiguous query prefix. The caller owns
// statements on success. A non-nil scalar borrows the first statement's AST.
func ParseSQLUdfBody(ctx context.Context, body string, lowerCaseTableNames int64, sqlMode string) (
	statements []tree.Statement, scalar tree.Expr, queryBody bool, err error,
) {
	scanner := mysql.NewScannerWithSQLMode(dialect.MYSQL, body, mysql.ParseSQLModeFlags(sqlMode))
	token, _ := scanner.Scan()
	for token == ';' {
		// The statement parser discards leading empty statements.
		token, _ = scanner.Scan()
	}
	// The MySQL SELECT entry points include TABLE, which the parser lowers
	// to SELECT. Top-level VALUES produces a different statement type, while
	// VALUES(column) can be a scalar expression.
	explicitQuery := token == mysql.SELECT || token == mysql.WITH || token == mysql.TABLE
	tryQuery := token == '('
	if token == mysql.PERFORM {
		// PERFORM is also an identifier. SELECT and WITH unambiguously start
		// its query production. A parenthesized term requires the parser to
		// determine whether it is part of a complete set operation.
		next, _ := scanner.Scan()
		explicitQuery = next == mysql.SELECT || next == mysql.WITH
		tryQuery = next == '('
	}
	mysql.PutScanner(scanner)
	if explicitQuery || tryQuery {
		statements, err = parsers.ParseWithSQLMode(ctx, dialect.MYSQL, body, lowerCaseTableNames, sqlMode)
		if err == nil {
			if selectStmt := firstSQLUdfSelect(statements); selectStmt != nil {
				if token == '(' {
					if subquery := sqlUdfParenthesizedScalar(selectStmt); subquery != nil {
						return statements, subquery, false, nil
					}
				}
				return statements, nil, true, nil
			}
			for _, statement := range statements {
				statement.Free()
			}
			err = moerr.NewParseError(ctx, "expected a query in SQL function body")
		}
		var syntaxErr mysql.PositionedErr
		if explicitQuery || !errors.As(err, &syntaxErr) {
			return nil, nil, true, err
		}
	}

	statements, err = parsers.ParseWithSQLMode(ctx, dialect.MYSQL, "select "+body, lowerCaseTableNames, sqlMode)
	if err != nil {
		return nil, nil, false, err
	}
	if selectStmt := firstSQLUdfSelect(statements); selectStmt != nil {
		if projection, ok := selectStmt.Select.(*tree.SelectClause); ok && projection != nil && len(projection.Exprs) > 0 &&
			projection.Exprs[0].Expr != nil {
			return statements, projection.Exprs[0].Expr, false, nil
		}
	}
	for _, statement := range statements {
		statement.Free()
	}
	return nil, nil, false, moerr.NewParseError(ctx, "expected a scalar expression in SQL function body")
}

// An unmodified parenthesized SELECT also parses as a scalar subquery. Reuse
// the parsed inner query and keep the scalar binder behavior for stored bodies
// of that form. Clauses attached outside the parentheses belong to the query.
func sqlUdfParenthesizedScalar(stmt *tree.Select) *tree.Subquery {
	paren, ok := stmt.Select.(*tree.ParenSelect)
	if !ok || stmt.TimeWindow != nil || len(stmt.OrderBy) != 0 || stmt.Limit != nil ||
		stmt.RankOption != nil || stmt.Ep != nil || len(stmt.IntoVars) != 0 || stmt.SelectLockInfo != nil {
		return nil
	}
	return tree.NewSubquery(paren, false)
}

func firstSQLUdfSelect(statements []tree.Statement) *tree.Select {
	if len(statements) == 0 {
		return nil
	}
	stmt, _ := statements[0].(*tree.Select)
	if stmt == nil || stmt.Select == nil {
		return nil
	}
	return stmt
}

type UdfWithContext struct {
	*Udf    `json:"udf"`
	Context map[string]string `json:"context"`
	// PlanContractVersion is retained only for the guarded bridge while the
	// typed RoutineCall plan node is rolled out. A missing or unknown value is
	// rejected before the handler is reached.
	PlanContractVersion int `json:"plan_contract_version"`
}

// PythonRoutineBody is the single supported Python routine definition.  The
// catalog must persist mode and NULL policy with the source so execution does
// not infer either from a generic SQL function class bit.
type PythonRoutineBody struct {
	DefinitionSchemaVersion int                    `json:"definition_schema_version"`
	Handler                 string                 `json:"handler"`
	Source                  string                 `json:"source,omitempty"`
	Mode                    string                 `json:"mode"`
	NullPolicy              string                 `json:"null_policy"`
	ABIContract             string                 `json:"abi_contract"`
	AdapterVersion          string                 `json:"adapter_version"`
	ArtifactDigest          string                 `json:"artifact_digest"`
	EnvironmentDigest       string                 `json:"environment_digest"`
	SDKVersion              string                 `json:"sdk_version"`
	ArgTypes                []PythonTypeDescriptor `json:"arg_types,omitempty"`
	ReturnType              *PythonTypeDescriptor  `json:"return_type,omitempty"`
	// A function that returns several values has ReturnTypes in place of
	// ReturnType, and ReturnNames when it names them.
	ReturnTypes []PythonTypeDescriptor `json:"return_types,omitempty"`
	ReturnNames []string               `json:"return_names,omitempty"`
}

// ReturnDescriptors is the descriptors of the values body returns, one for a
// single-value function.
func (body PythonRoutineBody) ReturnDescriptors() []PythonTypeDescriptor {
	if body.ReturnType != nil {
		return []PythonTypeDescriptor{*body.ReturnType}
	}
	return body.ReturnTypes
}

// ReturnValues is the values body returns, nil for a single-value function.
func (body PythonRoutineBody) ReturnValues() []ReturnValue {
	if body.ReturnTypes == nil {
		return nil
	}
	values := make([]ReturnValue, len(body.ReturnTypes))
	for i, descriptor := range body.ReturnTypes {
		name := ""
		if body.ReturnNames != nil {
			name = body.ReturnNames[i]
		}
		values[i] = NewReturnValue(name, descriptor.Type())
	}
	return values
}

// SetReturnValues sets the values body returns: values is nil or one value
// for a single-value function.
func (body *PythonRoutineBody) SetReturnValues(values []ReturnValue) error {
	body.ReturnType, body.ReturnTypes, body.ReturnNames = nil, nil, nil
	descriptors := make([]PythonTypeDescriptor, len(values))
	for i, v := range values {
		descriptor, err := NewPythonTypeDescriptor(v.Type())
		if err != nil {
			return errutil.Wrapf(err, "python routine return value %d", i+1)
		}
		descriptors[i] = descriptor
	}
	if len(values) == 1 {
		body.ReturnType = &descriptors[0]
		return nil
	}
	body.ReturnTypes = descriptors
	if len(values) > 0 && values[0].Name != "" {
		body.ReturnNames = make([]string, len(values))
		for i, v := range values {
			body.ReturnNames[i] = v.Name
		}
	}
	return nil
}

// PythonSignatureMetadata is the canonical identity metadata for a Python
// routine. The input descriptor is the overload key; the return descriptor is
// persisted alongside it because it is immutable for the lifetime of the
// Function identity even though it does not participate in overload choice.
// Both JSON values are canonical encodings of the exact Arrow descriptors.
//
// returns has one descriptor, or one per value of a function that returns
// several; the return descriptor of the latter is their JSON array.
func PythonSignatureMetadata(
	args []PythonTypeDescriptor,
	returns []PythonTypeDescriptor,
) (canonicalInput, canonicalReturn, fingerprint string, err error) {
	if len(returns) == 0 {
		return "", "", "", udferr.Newf("python routine is missing return descriptor")
	}
	if args == nil {
		args = []PythonTypeDescriptor{}
	}
	for index, descriptor := range args {
		if err := validatePythonTypeDescriptor(descriptor); err != nil {
			return "", "", "", errutil.Wrapf(err, "python routine argument descriptor %d", index)
		}
	}
	for index, descriptor := range returns {
		if err := validatePythonTypeDescriptor(descriptor); err != nil {
			return "", "", "", errutil.Wrapf(err, "python routine return descriptor %d", index)
		}
	}
	inputBytes, err := json.Marshal(args)
	if err != nil {
		return "", "", "", errutil.Wrapf(err, "marshal Python input descriptor")
	}
	var returnValue any = returns
	if len(returns) == 1 {
		returnValue = returns[0]
	}
	returnBytes, err := json.Marshal(returnValue)
	if err != nil {
		return "", "", "", errutil.Wrapf(err, "marshal Python return descriptor")
	}
	if len(inputBytes) > types.MaxStringSize || len(returnBytes) > types.MaxStringSize {
		return "", "", "", udferr.Newf("python signature descriptor exceeds the %d-byte catalog limit", types.MaxStringSize)
	}
	keyBytes, err := json.Marshal(struct {
		SchemaVersion int                    `json:"schema_version"`
		Input         []PythonTypeDescriptor `json:"input_descriptor"`
		Return        json.RawMessage        `json:"return_descriptor"`
	}{
		SchemaVersion: udf.PythonSignatureKeySchemaVersion,
		Input:         args,
		Return:        returnBytes,
	})
	if err != nil {
		return "", "", "", errutil.Wrapf(err, "marshal Python signature key")
	}
	digest := sha256.New()
	digest.Write([]byte("matrixone-python-udf-signature\x00"))
	digest.Write(keyBytes)
	return string(inputBytes), string(returnBytes), hex.EncodeToString(digest.Sum(nil)), nil
}

// DecodePythonRoutineBody decodes the one catalog representation accepted by
// the Python execution path.  Catalog data is an execution authority, so an
// unknown field or a second JSON value must be rejected instead of being
// silently ignored by encoding/json.
func DecodePythonRoutineBody(raw string) (PythonRoutineBody, error) {
	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.DisallowUnknownFields()
	var body PythonRoutineBody
	if err := decoder.Decode(&body); err != nil {
		return PythonRoutineBody{}, err
	}
	var extra json.RawMessage
	if err := decoder.Decode(&extra); err != io.EOF {
		if err == nil {
			return PythonRoutineBody{}, udferr.Newf("python routine body contains multiple JSON values")
		}
		return PythonRoutineBody{}, err
	}
	if err := body.Validate(); err != nil {
		return PythonRoutineBody{}, err
	}
	return body, nil
}

// PythonRoutineFingerprint returns the digest of the canonical current
// definition. The digest is persisted with an immutable revision and is
// checked before dispatch; source text alone is not an executable identity.
func PythonRoutineFingerprint(raw string) (string, error) {
	body, err := DecodePythonRoutineBody(raw)
	if err != nil {
		return "", err
	}
	return PythonRoutineBodyFingerprint(body)
}

func PythonRoutineBodyFingerprint(body PythonRoutineBody) (string, error) {
	if err := body.Validate(); err != nil {
		return "", err
	}
	return pythonudf.DefinitionFingerprint(
		body.DefinitionSchemaVersion,
		body.Handler, body.Mode, body.NullPolicy,
		body.ABIContract, body.AdapterVersion,
		body.ArtifactDigest, body.EnvironmentDigest, body.SDKVersion,
		body.ArgTypes, body.ReturnDescriptors(),
	)
}

// SQLRoutineFingerprint is the integrity key for the current shared SQL
// revision row.  The full typed SQL semantic IR is a later catalog field;
// until that field is published, the revision's canonical stored argument
// signature, return type, and SQL body form the bounded semantic definition
// accepted by the SQL binder.  Keeping this encoding here makes the writer,
// resolver, and plan-cache validator use one implementation instead of
// independently hashing source text.
func SQLRoutineFingerprint(body, argTypes, returnType string) (string, error) {
	if body == "" || returnType == "" {
		return "", udferr.Newf("SQL routine definition is incomplete")
	}
	encoded, err := json.Marshal(struct {
		SchemaVersion int    `json:"schema_version"`
		Body          string `json:"body"`
		ArgTypes      string `json:"arg_types"`
		ReturnType    string `json:"return_type"`
	}{
		SchemaVersion: udf.SQLDefinitionSchemaVersion,
		Body:          body,
		ArgTypes:      argTypes,
		ReturnType:    returnType,
	})
	if err != nil {
		return "", errutil.Wrapf(err, "marshal SQL routine definition")
	}
	digest := sha256.New()
	digest.Write([]byte("matrixone-sql-udf-definition\x00"))
	digest.Write(encoded)
	return hex.EncodeToString(digest.Sum(nil)), nil
}

// DecodeUdfWithContext is retained only as a diagnostic boundary for old
// persisted/demo plans. JSON is not an executable representation of a new
// Python routine, so callers must rebind the statement from the current typed
// catalog contract instead of decoding and dispatching this payload.
func DecodeUdfWithContext(raw []byte) (UdfWithContext, error) {
	_ = raw
	return UdfWithContext{}, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: Python JSON plan is not executable; rebind the statement from the current typed catalog contract")
}

// Validate checks fields that are independent of the catalog argument list.
// The argument count is checked by Udf.ValidatePythonTypeContract after the
// legacy catalog args column has been decoded.
func (body PythonRoutineBody) Validate() error {
	if body.DefinitionSchemaVersion != udf.PythonDefinitionSchemaVersion {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: python definition schema %d is not supported", body.DefinitionSchemaVersion)
	}
	if body.Handler == "" || body.Source == "" {
		return udferr.Newf("python routine handler and source are required")
	}
	if !utf8.ValidString(body.Source) {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: Python source is not valid UTF-8")
	}
	if int64(len([]byte(body.Source))) > pythonudf.DefaultMaxArtifactBytes {
		return udferr.Newf("RESOURCE_EXHAUSTED: Python source exceeds %d bytes", pythonudf.DefaultMaxArtifactBytes)
	}
	if strings.Contains(body.Handler, ":") {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: Python external handler import requires an immutable artifact catalog")
	}
	if body.Mode != "SCALAR" && body.Mode != "VECTOR" {
		return udferr.Newf("python routine has unsupported mode %q", body.Mode)
	}
	if body.NullPolicy != udf.NullCallHandler && body.NullPolicy != udf.NullReturnNull {
		return udferr.Newf("python routine has unsupported NULL policy %q", body.NullPolicy)
	}
	if body.ABIContract != udf.PythonABIContract || body.AdapterVersion != udf.PythonAdapterVersion {
		return udferr.Newf("python routine has unsupported ABI contract %q/%q", body.ABIContract, body.AdapterVersion)
	}
	if body.SDKVersion != udf.PythonSDKVersion {
		return udferr.Newf("python routine has unsupported SDK %q", body.SDKVersion)
	}
	if !udf.IsSHA256Digest(body.ArtifactDigest) || body.EnvironmentDigest == "" {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: Python definition has no immutable artifact/environment digest; use DROP and CREATE")
	}
	if body.ArtifactDigest != udf.PythonInlineArtifactDigest(body.Handler, body.Source) {
		return udferr.Newf("python routine artifact digest does not match its source")
	}
	environmentDigest, err := udf.PythonEnvironmentDigest()
	if err != nil {
		return errutil.Wrapf(err, "python routine environment digest is unavailable")
	}
	if body.EnvironmentDigest != environmentDigest {
		return udferr.Newf("python routine environment digest does not match the current contract")
	}
	if (body.ReturnType == nil) == (body.ReturnTypes == nil) {
		return udferr.Newf("python routine must have one return descriptor or a list of them")
	}
	if body.ReturnTypes != nil && len(body.ReturnTypes) < 2 {
		return udferr.Newf("python routine returns %d values; a multi-value routine returns at least two", len(body.ReturnTypes))
	}
	if body.ReturnType != nil && body.ReturnNames != nil {
		return udferr.Newf("python routine names the values of a single-value function")
	}
	if body.ReturnNames != nil && len(body.ReturnNames) != len(body.ReturnTypes) {
		return udferr.Newf("python routine names %d of %d returned values", len(body.ReturnNames), len(body.ReturnTypes))
	}
	for i, descriptor := range body.ArgTypes {
		if err := validatePythonTypeDescriptor(descriptor); err != nil {
			return errutil.Wrapf(err, "python routine argument descriptor %d", i)
		}
	}
	for i, descriptor := range body.ReturnDescriptors() {
		if err := validatePythonTypeDescriptor(descriptor); err != nil {
			return errutil.Wrapf(err, "python routine return descriptor %d", i)
		}
	}
	if body.ReturnTypes != nil {
		if err := udf.ValidateReturnValues(body.ReturnValues(), func(types.T) bool { return true }, "Python"); err != nil {
			return err
		}
		if body.ReturnNames != nil && body.ReturnNames[0] == "" {
			return udferr.Newf("python routine has an empty returned value name")
		}
	}
	return nil
}

// PythonTypeDescriptor is the single Arrow ABI descriptor used by both plan
// resolution and the Python adapter. The UDF package keeps it as an alias so
// the catalog body and the Arrow metadata cannot drift independently.
type PythonTypeDescriptor = pythonudf.TypeDescriptor

func NewPythonTypeDescriptor(typ types.Type) (PythonTypeDescriptor, error) {
	return pythonudf.NewTypeDescriptor(typ)
}

type Arg struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

// GetRoutineCall materializes the immutable typed call metadata used by the
// physical external evaluator. Statement identity and session values are
// deliberately absent: a prepared plan may outlive the statement that bound
// it, so the physical evaluator must construct those values from the current
// process at execution time.
func (u *Udf) GetRoutineCall() (*plan.RoutineCall, error) {
	if u == nil {
		return nil, udferr.Newf("routine call requires a non-nil routine")
	}
	if _, ok := udf.InProcessDefinitionSchemaVersion(u.Language); ok {
		return u.getInProcessRoutineCall()
	}
	if u.Language != udf.LanguagePython {
		return nil, udferr.Newf("routine call has unsupported language %q", u.Language)
	}
	if u.FunctionID <= 0 || u.DatabaseID == 0 || u.Revision == 0 || u.NamespaceVersion == 0 {
		return nil, udferr.Newf("python routine has no stable catalog identity or revision")
	}
	body, err := DecodePythonRoutineBody(u.Body)
	if err != nil {
		return nil, err
	}
	fingerprint, err := PythonRoutineFingerprint(u.Body)
	if err != nil {
		return nil, err
	}
	// The decoded immutable body is the source of truth for the executable
	// Arrow signature. Do not rebuild it from the mutable legacy Udf fields;
	// doing so could produce a plan whose fingerprint describes one signature
	// while its argument types describe another damaged catalog row.
	argTypes := make([]types.Type, len(body.ArgTypes))
	for i, descriptor := range body.ArgTypes {
		argTypes[i] = descriptor.Type()
	}
	arguments := make([]*plan.Type, len(argTypes))
	for i, typ := range argTypes {
		arguments[i] = type2PlanType(typ)
	}
	// A multi-value routine is bound to the call of one value: the call's
	// return type is that value's, set by the binder (bindPythonUdf).
	returnType := type2PlanType(body.ReturnDescriptors()[0].Type())
	return &plan.RoutineCall{
		ContractVersion:      udf.PythonPlanContractVersion,
		NamespaceFingerprint: u.NamespaceFingerprint,
		FunctionRef: &plan.FunctionRef{
			FunctionId:       uint64(u.FunctionID),
			Revision:         u.Revision,
			NamespaceVersion: u.NamespaceVersion,
			AccountId:        u.AccountID,
			DatabaseId:       u.DatabaseID,
		},
		Language:      udf.LanguagePython,
		ArgumentTypes: arguments,
		ReturnType:    *returnType,
		Volatility:    "VOLATILE",
		NullPolicy:    body.NullPolicy,
		MayError:      true,
		SecurityMode:  "INVOKER",
		Leakproof:     false,
		Implementation: &plan.RoutineCall_Python{Python: &plan.PythonRoutineImplementation{
			Handler:                 body.Handler,
			AbiContract:             body.ABIContract,
			AdapterVersion:          body.AdapterVersion,
			ArtifactDigest:          body.ArtifactDigest,
			EnvironmentDigest:       body.EnvironmentDigest,
			SdkVersion:              body.SDKVersion,
			DefinitionSchemaVersion: int32(body.DefinitionSchemaVersion),
			Mode:                    body.Mode,
			NullPolicy:              body.NullPolicy,
			DefinitionFingerprint:   fingerprint,
		}},
	}, nil
}

// getInProcessRoutineCall builds the common catalog envelope for a current
// SQL, Starlark or jq revision. The binder expands a SQL body; a script call
// runs the body this record carries. The exact revision and integrity key are
// retained in the plan dependency so replace/drop cannot silently reuse the
// old definition.
func (u *Udf) getInProcessRoutineCall() (*plan.RoutineCall, error) {
	schemaVersion, _ := udf.InProcessDefinitionSchemaVersion(u.Language)
	if u.FunctionID <= 0 || u.DatabaseID == 0 || u.Revision == 0 || u.NamespaceVersion == 0 {
		return nil, udferr.Newf("%s routine has no stable catalog identity or revision", u.Language)
	}
	if u.SemanticDefinitionSchemaVersion != schemaVersion || !udf.IsSHA256Digest(u.DefinitionFingerprint) {
		return nil, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: %s routine has no supported semantic definition", u.Language)
	}
	argTypes := u.GetArgsType()
	arguments := make([]*plan.Type, len(argTypes))
	for index, typ := range argTypes {
		arguments[index] = type2PlanType(typ)
	}
	returnType := type2PlanType(u.GetRetType())
	var scriptBody string
	if IsScriptLanguage(u.Language) {
		scriptBody = u.Body
	}
	volatility := u.Volatility
	if volatility == "" {
		volatility = "VOLATILE"
	}
	nullPolicy := u.NullPolicy
	if nullPolicy == "" {
		nullPolicy = udf.NullCallHandler
	}
	return &plan.RoutineCall{
		ContractVersion:      udf.RoutinePlanContractVersion,
		NamespaceFingerprint: u.NamespaceFingerprint,
		FunctionRef: &plan.FunctionRef{
			FunctionId:       uint64(u.FunctionID),
			Revision:         u.Revision,
			NamespaceVersion: u.NamespaceVersion,
			AccountId:        u.AccountID,
			DatabaseId:       u.DatabaseID,
		},
		Language:      u.Language,
		ArgumentTypes: arguments,
		ReturnType:    *returnType,
		Volatility:    volatility,
		NullPolicy:    nullPolicy,
		MayError:      true,
		SecurityMode:  "DEFINER",
		Leakproof:     false,
		// Script languages carry their fingerprint, and the body the call
		// runs, in the same in-process implementation record; Language tells
		// them apart.
		Implementation: &plan.RoutineCall_Sql{Sql: &plan.SqlRoutineImplementation{
			DefinitionFingerprint:           []byte(u.DefinitionFingerprint),
			SemanticDefinitionSchemaVersion: int32(u.SemanticDefinitionSchemaVersion),
			Body:                            scriptBody,
		}},
	}, nil
}

func (u *Udf) GetArgsPlanType() []*plan.Type {
	args := u.GetArgsType()
	result := make([]*plan.Type, len(args))
	for i, typ := range args {
		result[i] = type2PlanType(typ)
	}
	return result
}
func (u *Udf) GetRetPlanType() *plan.Type { return type2PlanType(u.GetRetType()) }
func (u *Udf) GetArgsType() []types.Type {
	if u.Language == udf.LanguagePython {
		// Resolver-created routines always set PythonReturnType when the
		// canonical descriptor has been loaded.  Keeping the fallback makes
		// the generic Udf value usable by planner tests and by the SQL-side
		// preflight checks without allowing a real Python call to skip body
		// validation: GetRoutineCall decodes and validates Body again.
		if u.PythonReturnType == nil && u.PythonArgTypes == nil {
			return u.ArgsType
		}
		args := make([]types.Type, len(u.PythonArgTypes))
		for i, descriptor := range u.PythonArgTypes {
			args[i] = descriptor.Type()
		}
		return args
	}
	return u.ArgsType
}
func (u *Udf) GetRetType() types.Type {
	if u.IsMultiValue() {
		return types.New(types.T_tuple, 0, 0)
	}
	if u.Language == udf.LanguagePython {
		if u.PythonReturnType == nil {
			return UdfTypeID(u.RetType).ToType()
		}
		return u.PythonReturnType.Type()
	}
	if u.NativeReturnType != nil {
		return *u.NativeReturnType
	}
	return UdfTypeID(u.RetType).ToType()
}

// UdfTypeID is the type of a catalog argument or return type name. The
// catalog names a vector type by its SQL name, vecf32 for one, which
// types.Types does not hold.
func UdfTypeID(name string) types.T {
	if t, ok := types.ArrayTypeBySQLName(name); ok {
		return t
	}
	return types.Types[name]
}

// isInProcess reports whether the routine runs in the CN under the
// in-process revision contract (SQL, Starlark, jq).
func (u *Udf) isInProcess() bool {
	_, ok := udf.InProcessDefinitionSchemaVersion(u.Language)
	return ok
}

// LoadPythonTypeContract loads the exact type metadata persisted in the Python
// routine body. Python execution has one ABI, so an incomplete body is
// rejected instead of being reinterpreted through the legacy logical-type
// columns.
func (u *Udf) LoadPythonTypeContract() error {
	if u == nil || u.isInProcess() {
		return nil
	}
	if u.Language != udf.LanguagePython {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: unsupported routine language %q", u.Language)
	}
	u.PythonArgTypes = nil
	u.PythonReturnType = nil
	u.PythonReturnValues = nil
	body, err := DecodePythonRoutineBody(u.Body)
	if err != nil {
		return err
	}
	u.PythonArgTypes = append([]PythonTypeDescriptor(nil), body.ArgTypes...)
	// A multi-value routine keeps its first descriptor here, so the type
	// contract has one shape; GetRetType reports its values as a tuple.
	returnType := body.ReturnDescriptors()[0]
	u.PythonReturnType = &returnType
	u.PythonReturnValues = body.ReturnValues()
	return nil
}

// ValidatePythonTypeContract checks the descriptor count after catalog
// argument names have been decoded. LoadPythonTypeContract deliberately runs
// before that decode during lookup, so this second check closes the only point
// where an argument list and its exact ABI could otherwise diverge.
func (u *Udf) ValidatePythonTypeContract() error {
	if u == nil || u.isInProcess() {
		return nil
	}
	if u.Language != udf.LanguagePython {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: unsupported routine language %q", u.Language)
	}
	if u.PythonReturnType == nil {
		return udferr.Newf("python routine is missing return descriptor")
	}
	if len(u.PythonArgTypes) != len(u.Args) {
		return udferr.Newf("python routine has %d descriptors for %d arguments", len(u.PythonArgTypes), len(u.Args))
	}
	for i, descriptor := range u.PythonArgTypes {
		if err := validatePythonTypeDescriptor(descriptor); err != nil {
			return errutil.Wrapf(err, "python routine argument descriptor %d", i)
		}
	}
	return validatePythonTypeDescriptor(*u.PythonReturnType)
}

// ValidatePythonCatalogSignature verifies the logical type columns that are
// retained by mo_user_defined_function/mo_function_revisions against the
// exact Arrow descriptors in the Python implementation.  The legacy columns
// intentionally omit width and scale, so they cannot replace the descriptor;
// they still must agree on the logical OID or a damaged catalog row could be
// selected by overload resolution and dispatched with a different ABI.
func (u *Udf) ValidatePythonCatalogSignature() error {
	if u == nil || u.isInProcess() {
		return nil
	}
	if u.Language != udf.LanguagePython {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: unsupported routine language %q", u.Language)
	}
	if len(u.Args) != len(u.PythonArgTypes) || u.PythonReturnType == nil {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: Python catalog signature is incomplete")
	}
	for index, argument := range u.Args {
		if argument == nil || !pythonCatalogTypeNameMatches(argument.Type, u.PythonArgTypes[index].Type().Oid) {
			name := "<nil>"
			if argument != nil {
				name = argument.Type
			}
			return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: Python catalog argument %d type %q does not match its descriptor", index+1, name)
		}
	}
	if u.PythonReturnValues != nil {
		if u.RetType != MultiReturnTypeName(len(u.PythonReturnValues)) {
			return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: Python catalog return type %q does not match its %d values", u.RetType, len(u.PythonReturnValues))
		}
		return nil
	}
	if !pythonCatalogTypeNameMatches(u.RetType, u.PythonReturnType.Type().Oid) {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: Python catalog return type %q does not match its descriptor", u.RetType)
	}
	return nil
}

func pythonCatalogTypeNameMatches(name string, oid types.T) bool {
	name = strings.ToLower(strings.TrimSpace(name))
	return name == PythonCatalogTypeName(types.Type{Oid: oid})
}

// PythonCatalogTypeName returns the logical type name stored in the shared
// catalog signature columns for a Python descriptor.  The exact width and
// scale remain in the typed descriptor; the historical logical namespace
// intentionally represents both supported decimal physical widths as
// "decimal".
func PythonCatalogTypeName(typ types.Type) string {
	// typeswitch:partial the Python ABI supports only DECIMAL64 and DECIMAL128. DECIMAL256 has no Python descriptor.
	if typ.Oid == types.T_decimal64 || typ.Oid == types.T_decimal128 {
		return "decimal"
	}
	return strings.ToLower(typ.Oid.String())
}

func validatePythonTypeDescriptor(descriptor PythonTypeDescriptor) error {
	typ := descriptor.Type()
	canonical, err := NewPythonTypeDescriptor(typ)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(canonical, descriptor) {
		return udferr.Newf("descriptor is not canonical for %s", typ.String())
	}
	if _, err := descriptor.Fingerprint(); err != nil {
		return errutil.Wrapf(err, "descriptor has no valid Arrow physical type")
	}
	return nil
}
func type2PlanType(typ types.Type) *plan.Type {
	return &plan.Type{Id: int32(typ.Oid), Width: typ.Width, Scale: typ.Scale, Charset: uint32(typ.Charset)}
}

func UdfArgTypeMatch(from []types.Type, to []types.T) (bool, int) {
	status, cost := tryToMatch(from, to)
	return status != matchFailed, cost
}
func UdfArgTypeCast(from []types.Type, to []types.T) []types.Type {
	castType := make([]types.Type, len(from))
	for i := range castType {
		if to[i] == from[i].Oid {
			castType[i] = from[i]
		} else {
			castType[i] = to[i].ToType()
			SetTargetScaleFromSource(&from[i], &castType[i])
		}
	}
	return castType
}
