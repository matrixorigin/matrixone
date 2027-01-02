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
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function/internal/jsonschema"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function/internal/regexp2"
	regexp2syntax "github.com/matrixorigin/matrixone/pkg/sql/plan/function/internal/regexp2/syntax"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const (
	jsonSchemaCacheMaxRawBytes      = 1 << 20 // 1 MiB raw schema ceiling
	jsonSchemaCacheMaxTotalBytes    = 4 << 20 // 4 MiB raw + compiled ceiling
	jsonSchemaRegexp2CNMaxBytes     = int64(32 << 20)
	jsonSchemaRegexp2BatchCacheCap  = int64(8 << 20)
	jsonSchemaRegexp2MaxRowEvals    = 64
	jsonSchemaRegexp2MaxRowDuration = 2 * time.Second
)

var jsonSchemaRegexp2ActiveBytes atomic.Int64

// byteJsonValue is a transient read-only jsonschema.Value view over a
// validated bytejson.ByteJson. It never copies ordinary scalars/containers and
// MUST NOT outlive the current Compile or Validate call.
type byteJsonValue struct {
	bj       bytejson.ByteJson
	kind     jsonschema.Kind
	decInt   int64
	decUint  uint64
	decFloat float64
}

func makeByteJsonValue(bj bytejson.ByteJson) (byteJsonValue, error) {
	v := byteJsonValue{bj: bj}
	switch bj.Type {
	case bytejson.TpCodeLiteral:
		if bj.IsNull() {
			v.kind = jsonschema.KindNull
		} else {
			v.kind = jsonschema.KindBool
		}
	case bytejson.TpCodeInt64:
		v.kind = jsonschema.KindInt64
	case bytejson.TpCodeUint64:
		v.kind = jsonschema.KindUint64
	case bytejson.TpCodeFloat64:
		v.kind = jsonschema.KindFloat64
	case bytejson.TpCodeString, bytejson.TpCodeDate, bytejson.TpCodeTime, bytejson.TpCodeDatetime,
		bytejson.TpCodeBlob, bytejson.TpCodeOpaque, bytejson.TpCodeBit:
		v.kind = jsonschema.KindString
	case bytejson.TpCodeArray:
		v.kind = jsonschema.KindArray
	case bytejson.TpCodeObject:
		v.kind = jsonschema.KindObject
	case bytejson.TpCodeDecimal:
		k, i, u, f, err := parseByteJsonDecimalNumber(bj.GetString())
		if err != nil {
			return byteJsonValue{}, err
		}
		v.kind = k
		v.decInt = i
		v.decUint = u
		v.decFloat = f
	default:
		return byteJsonValue{}, moerr.NewInvalidInputNoCtxf("invalid json type '%v'", bj.Type)
	}
	return v, nil
}

// parseByteJsonDecimalNumber matches bytejson.parseNumberWithContext and MySQL
// to_string() -> RapidJSON ParseNumber classification.
func parseByteJsonDecimalNumber(raw []byte) (jsonschema.Kind, int64, uint64, float64, error) {
	s := string(raw)
	if strings.ContainsAny(s, "Ee.") {
		f, err := strconv.ParseFloat(s, 64)
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return 0, 0, 0, 0, moerr.NewInvalidInputNoCtx("json decimal number out of range")
		}
		return jsonschema.KindFloat64, 0, 0, f, nil
	}
	if i, err := strconv.ParseInt(s, 10, 64); err == nil {
		return jsonschema.KindInt64, i, 0, 0, nil
	}
	if u, err := strconv.ParseUint(s, 10, 64); err == nil {
		return jsonschema.KindUint64, 0, u, 0, nil
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, 0, 0, 0, moerr.NewInvalidInputNoCtx("json decimal number out of range")
	}
	return jsonschema.KindFloat64, 0, 0, f, nil
}

func (v byteJsonValue) Kind() jsonschema.Kind { return v.kind }

func (v byteJsonValue) Bool() bool {
	return len(v.bj.Data) > 0 && v.bj.Data[0] == bytejson.LiteralTrue
}

func (v byteJsonValue) Int64() int64 {
	if v.bj.Type == bytejson.TpCodeDecimal {
		return v.decInt
	}
	return v.bj.GetInt64()
}

func (v byteJsonValue) Uint64() uint64 {
	if v.bj.Type == bytejson.TpCodeDecimal {
		return v.decUint
	}
	return v.bj.GetUint64()
}

func (v byteJsonValue) Float64() float64 {
	if v.bj.Type == bytejson.TpCodeDecimal {
		return v.decFloat
	}
	return v.bj.GetFloat64()
}

func (v byteJsonValue) StringScratchBytes() int {
	switch v.bj.Type {
	case bytejson.TpCodeOpaque, bytejson.TpCodeBit:
		return base64.StdEncoding.EncodedLen(len(v.bj.GetString()))
	case bytejson.TpCodeBlob:
		// Unquote may unwrap a persisted bit value or wrap MySQL opaque
		// text at 76 columns. Include intermediate buffers and the byte copy.
		return 64 + 5*len(v.bj.GetString())
	default:
		return 0
	}
}

func (v byteJsonValue) StringBytes() ([]byte, error) {
	switch v.bj.Type {
	case bytejson.TpCodeString, bytejson.TpCodeDate, bytejson.TpCodeTime, bytejson.TpCodeDatetime:
		return v.bj.GetString(), nil
	case bytejson.TpCodeOpaque, bytejson.TpCodeBit:
		out := make([]byte, v.StringScratchBytes())
		base64.StdEncoding.Encode(out, v.bj.GetString())
		return out, nil
	case bytejson.TpCodeBlob:
		s, err := v.bj.Unquote()
		if err != nil {
			return nil, err
		}
		return []byte(s), nil
	default:
		return nil, nil
	}
}

func (v byteJsonValue) ArrayLen() int {
	return v.bj.GetElemCnt()
}

func (v byteJsonValue) ArrayElem(i int) (jsonschema.Value, error) {
	return makeByteJsonValue(v.bj.GetArrayElem(i))
}

func (v byteJsonValue) ObjectLen() int {
	return v.bj.GetElemCnt()
}

func (v byteJsonValue) ObjectKey(i int) []byte {
	return v.bj.GetObjectKey(i)
}

func (v byteJsonValue) ObjectVal(i int) (jsonschema.Value, error) {
	return makeByteJsonValue(v.bj.GetObjectVal(i))
}

func (v byteJsonValue) ObjectLookup(key []byte) (jsonschema.Value, bool, error) {
	n := v.bj.GetElemCnt()
	idx := sort.Search(n, func(i int) bool {
		return bytes.Compare(v.bj.GetObjectKey(i), key) >= 0
	})
	if idx < n && bytes.Equal(v.bj.GetObjectKey(idx), key) {
		val, err := makeByteJsonValue(v.bj.GetObjectVal(idx))
		return val, true, err
	}
	return nil, false, nil
}

func (v byteJsonValue) ByteSize() int {
	return 1 + len(v.bj.Data)
}

// --- Two-tier Regex Compiler & Batch-local Tier-2 Cache ---

type jsonSchemaRegexCompiler struct{}

type jsonSchemaTier2Matcher struct {
	translated   string
	plan         regexp2EvaluationPlan
	compileBytes int
}

func (jsonSchemaRegexCompiler) CompileRegex(translated string, tier jsonschema.RegexTier) (jsonschema.RegexMatcher, int, error) {
	if tier == jsonschema.RegexTier1 {
		return jsonschema.DefaultRegexCompiler{}.CompileRegex(translated, tier)
	}
	// Reserve for the parser, instructions, rune and character-set tables,
	// plus the worst-case Boyer-Moore prefix: a 256-slice directory and one
	// 256-int page per rune. Charge this again for the batch-local program.
	compileBytes := 64<<10 + 32*len(translated) + (regexp2syntax.MaxPrefixSize+4)*256*8
	for _, r := range translated {
		switch r {
		case '(', '[', '|', '*', '+', '?', '{', '\\':
			compileBytes += 128
		}
	}
	// Scrub raw pattern text from compile errors (parser.go:64-66).
	compileError := func() error {
		return moerr.NewInvalidArgNoCtx("json_schema_regex", "regular expression exceeds supported limits or cannot be compiled")
	}
	if compileBytes > regexp2MaxEvaluationMemoryBytes {
		return nil, 0, compileError()
	}
	reserved, err := acquireRegexp2BudgetFrom(&jsonSchemaRegexp2ActiveBytes, jsonSchemaRegexp2CNMaxBytes, int64(compileBytes))
	if err != nil {
		return nil, 0, compileError()
	}
	defer jsonSchemaRegexp2ActiveBytes.Add(-reserved)
	_, code, err := parseRegexp2Expression(translated, regexp2syntax.ECMAScript)
	if err != nil {
		return nil, 0, compileError()
	}
	plan, err := newRegexp2EvaluationPlan(code)
	if err != nil {
		return nil, 0, err
	}
	// Only the translated text and a pointer-free record per repeat
	// survive the batch. The schema never owns regexp2's Code or runner.
	retained := 128 + len(translated) + 64*cap(plan.repeats)
	return &jsonSchemaTier2Matcher{
		translated:   strings.Clone(translated),
		plan:         plan,
		compileBytes: compileBytes,
	}, retained, nil
}

type tier2BatchEntry struct {
	key     string
	re      *regexp2.Regexp
	charged int64
}

// jsonSchemaRegexEvalCtx manages batch-scoped Tier-2 regexp2 compilation with
// continuous residency charging against jsonSchemaRegexp2ActiveBytes and
// deterministic per-row evaluation limits.
type jsonSchemaRegexEvalCtx struct {
	entries    map[string]*tier2BatchEntry
	order      []string
	liveBytes  int64
	rowEvals   int
	rowElapsed time.Duration
}

func newJsonSchemaRegexEvalCtx() *jsonSchemaRegexEvalCtx {
	return &jsonSchemaRegexEvalCtx{}
}

func (c *jsonSchemaRegexEvalCtx) ResetRow() {
	c.rowEvals = 0
	c.rowElapsed = 0
}

func (c *jsonSchemaRegexEvalCtx) Close() {
	if c == nil {
		return
	}
	if c.liveBytes != 0 {
		jsonSchemaRegexp2ActiveBytes.Add(-c.liveBytes)
		c.liveBytes = 0
	}
	c.entries = nil
	c.order = nil
}

func (c *jsonSchemaRegexEvalCtx) evictOldestExcept(keepKey string) bool {
	for idx, k := range c.order {
		if k == keepKey {
			continue
		}
		if e, ok := c.entries[k]; ok {
			if e.charged != 0 {
				jsonSchemaRegexp2ActiveBytes.Add(-e.charged)
				c.liveBytes -= e.charged
			}
			delete(c.entries, k)
		}
		c.order = slices.Delete(c.order, idx, idx+1)
		return true
	}
	return false
}

func (c *jsonSchemaRegexEvalCtx) acquireMatcher(m *jsonSchemaTier2Matcher, subjectLen int, evalBytes int64) (*regexp2.Regexp, error) {
	needed := evalBytes + int64(subjectLen)*16 + 64<<10
	if needed > jsonSchemaRegexp2BatchCacheCap {
		return nil, moerr.NewInvalidArgNoCtx("json_schema_regex", "regular expression evaluation exceeds the maximum supported memory")
	}

	if c.entries == nil {
		c.entries = make(map[string]*tier2BatchEntry, 4)
	}
	if existing, ok := c.entries[m.translated]; ok {
		if needed > existing.charged {
			delta := needed - existing.charged
			for c.liveBytes+delta > jsonSchemaRegexp2BatchCacheCap {
				if !c.evictOldestExcept(m.translated) {
					return nil, moerr.NewInvalidArgNoCtx("json_schema_regex", "regular expression evaluation exceeds the maximum supported memory")
				}
			}
			reserved, err := acquireRegexp2BudgetFrom(&jsonSchemaRegexp2ActiveBytes, jsonSchemaRegexp2CNMaxBytes, delta)
			if err != nil {
				return nil, err
			}
			existing.charged += reserved
			c.liveBytes += reserved
		}
		return existing.re, nil
	}

	for c.liveBytes+needed > jsonSchemaRegexp2BatchCacheCap {
		if !c.evictOldestExcept("") {
			break
		}
	}
	reserved, err := acquireRegexp2BudgetFrom(&jsonSchemaRegexp2ActiveBytes, jsonSchemaRegexp2CNMaxBytes, needed)
	if err != nil {
		return nil, err
	}
	re, err := compileRegexp2ExpressionWithOptions(m.translated, regexp2.ECMAScript, nil, 0, false)
	if err != nil {
		jsonSchemaRegexp2ActiveBytes.Add(-reserved)
		return nil, moerr.NewInvalidArgNoCtx("json_schema_regex", "regular expression cannot be compiled")
	}
	entry := &tier2BatchEntry{
		key:     m.translated,
		re:      re,
		charged: reserved,
	}
	c.entries[m.translated] = entry
	c.order = append(c.order, m.translated)
	c.liveBytes += reserved
	return re, nil
}

func (m *jsonSchemaTier2Matcher) Match(ctx context.Context, evalCtx jsonschema.RegexEvalContext, subject []byte) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if len(subject) > regexp2MaxSubjectBytes {
		return false, moerr.NewInvalidArg(ctx, "json_schema_regex", "regular expression subject exceeds maximum supported size")
	}
	batchCtx, ok := evalCtx.(*jsonSchemaRegexEvalCtx)
	if !ok || batchCtx == nil {
		batchCtx = newJsonSchemaRegexEvalCtx()
		defer batchCtx.Close()
	}

	batchCtx.rowEvals++
	if batchCtx.rowEvals > jsonSchemaRegexp2MaxRowEvals {
		return false, moerr.NewInvalidArg(ctx, "json_schema_regex", "regular expression evaluation count exceeds per-row limit")
	}
	if batchCtx.rowElapsed >= jsonSchemaRegexp2MaxRowDuration {
		return false, moerr.NewInvalidArg(ctx, "json_schema_regex", "regular expression cumulative evaluation time exceeds per-row limit")
	}

	evalBytes, err := m.plan.memoryBudget(utf8.RuneCount(subject), m.compileBytes)
	if err != nil {
		return false, err
	}
	re, err := batchCtx.acquireMatcher(m, len(subject), evalBytes)
	if err != nil {
		return false, err
	}

	timeout := regexp2MatchTimeout
	if remaining := jsonSchemaRegexp2MaxRowDuration - batchCtx.rowElapsed; remaining < timeout {
		timeout = remaining
	}
	if deadline, hasDeadline := ctx.Deadline(); hasDeadline {
		ctxRemaining := time.Until(deadline)
		if ctxRemaining <= 0 {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			return false, context.DeadlineExceeded
		}
		if ctxRemaining < timeout {
			timeout = ctxRemaining
		}
	}
	if timeout < time.Millisecond {
		timeout = time.Millisecond
	}
	re.MatchTimeout = timeout

	runes := []rune(string(subject))
	start := time.Now()
	matched, err := re.MatchRunes(runes)
	batchCtx.rowElapsed += time.Since(start)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return false, ctxErr
	}
	if err != nil {
		// Scrub user subject text from regexp2 timeout errors (runner.go:1572).
		return false, regexp2MatchError(err)
	}
	if batchCtx.rowElapsed > jsonSchemaRegexp2MaxRowDuration {
		return false, moerr.NewInvalidArg(ctx, "json_schema_regex", "regular expression cumulative evaluation time exceeds per-row limit")
	}
	return matched, nil
}

// --- Input Parsing & Operator State ---

type jsonSchemaInputDecoder func(ctx context.Context, raw []byte, fnName string) (bytejson.ByteJson, error)

func decodeJsonSchemaString(ctx context.Context, raw []byte, fnName string) (bytejson.ByteJson, error) {
	if err := ctx.Err(); err != nil {
		return bytejson.Null, err
	}
	if len(raw) > jsonschema.MaxSchemaBytes {
		return bytejson.Null, moerr.NewInvalidArg(ctx, fnName, "JSON schema exceeds maximum supported size")
	}
	bj, err := types.ParseSliceToByteJsonWithDepthLimit(raw, bytejson.JSONDocumentMaxNestingDepth)
	if err != nil {
		return bytejson.Null, jsonSchemaParseError(ctx, fnName, err, "invalid schema JSON")
	}
	if err := ctx.Err(); err != nil {
		return bytejson.Null, err
	}
	return bj, nil
}

func decodeJsonSchemaBinary(ctx context.Context, raw []byte, fnName string) (bytejson.ByteJson, error) {
	if err := ctx.Err(); err != nil {
		return bytejson.Null, err
	}
	if len(raw) > jsonschema.MaxSchemaBytes {
		return bytejson.Null, moerr.NewInvalidArg(ctx, fnName, "JSON schema exceeds maximum supported size")
	}
	if len(raw) == 0 {
		return bytejson.Null, moerr.NewInvalidArg(ctx, fnName, "invalid schema JSON")
	}
	bj := types.DecodeJson(raw)
	if err := bytejson.ValidateStoredJSONDocument(bj); err != nil {
		return bytejson.Null, jsonSchemaParseError(ctx, fnName, err, "invalid schema JSON")
	}
	if err := ctx.Err(); err != nil {
		return bytejson.Null, err
	}
	return bj, nil
}

func decodeJsonDocString(ctx context.Context, raw []byte, fnName string) (bytejson.ByteJson, error) {
	if err := ctx.Err(); err != nil {
		return bytejson.Null, err
	}
	bj, err := types.ParseSliceToByteJsonWithDepthLimit(raw, bytejson.JSONDocumentMaxNestingDepth)
	if err != nil {
		return bytejson.Null, jsonSchemaParseError(ctx, fnName, err, "invalid document JSON")
	}
	if err := ctx.Err(); err != nil {
		return bytejson.Null, err
	}
	return bj, nil
}

func decodeJsonDocBinary(ctx context.Context, raw []byte, fnName string) (bytejson.ByteJson, error) {
	if err := ctx.Err(); err != nil {
		return bytejson.Null, err
	}
	if len(raw) == 0 {
		return bytejson.Null, moerr.NewInvalidArg(ctx, fnName, "invalid document JSON")
	}
	bj := types.DecodeJson(raw)
	if err := bytejson.ValidateStoredJSONDocument(bj); err != nil {
		return bytejson.Null, jsonSchemaParseError(ctx, fnName, err, "invalid document JSON")
	}
	if err := ctx.Err(); err != nil {
		return bytejson.Null, err
	}
	return bj, nil
}

func selectJsonSchemaDecoder(isStr bool) jsonSchemaInputDecoder {
	if isStr {
		return decodeJsonSchemaString
	}
	return decodeJsonSchemaBinary
}

func selectJsonDocDecoder(isStr bool) jsonSchemaInputDecoder {
	if isStr {
		return decodeJsonDocString
	}
	return decodeJsonDocBinary
}

func jsonSchemaParseError(ctx context.Context, fnName string, err error, invalidReason string) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	if bytejson.IsJSONDocumentDepthError(err) {
		return moerr.NewInvalidArg(ctx, fnName, jsonschema.ErrReasonDepth)
	}
	return moerr.NewInvalidArg(ctx, fnName, invalidReason)
}

func compileByteJsonDraft4Schema(ctx context.Context, fnName string, schemaBJ bytejson.ByteJson) (*jsonschema.CompiledSchema, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	sv, err := makeByteJsonValue(schemaBJ)
	if err != nil {
		return nil, moerr.NewInvalidArg(ctx, fnName, err.Error())
	}
	return jsonschema.Compile(ctx, fnName, sv, jsonSchemaRegexCompiler{})
}

func buildNativeSchemaValidationReport(res jsonschema.ValidationResult) (bytejson.ByteJson, error) {
	if res.Valid {
		return bytejson.CreateByteJSON(map[string]any{
			"valid": true,
		})
	}
	return bytejson.CreateByteJSON(map[string]any{
		"valid":                 false,
		"reason":                res.Err.Reason(),
		"schema-location":       res.Err.SchemaLocation,
		"document-location":     res.Err.DocumentLocation,
		"schema-failed-keyword": res.Err.Keyword,
	})
}

func hasEvaluableJsonSchemaDoc(p vector.FunctionParameterWrapper[types.Varlena], length int) bool {
	for i := uint64(0); i < uint64(length); i++ {
		_, null := p.GetStrValue(i)
		if !null {
			return true
		}
	}
	return false
}

// opBuiltInJsonSchema owns an exclusive, expression-local 1-entry cache for
// constant schemas (Decision D5). Each expression executor obtains its own
// instance via overload.newOp, so no mutex is required.
type opBuiltInJsonSchema struct {
	boolResult  bool
	fnName      string
	hasCached   bool
	cachedIsStr bool
	cachedRaw   []byte
	compiled    *jsonschema.CompiledSchema
	compileHits uint64
	compiles    uint64
}

func newOpBuiltInJsonSchema(boolResult bool) *opBuiltInJsonSchema {
	name := "json_schema_validation_report"
	if boolResult {
		name = "json_schema_valid"
	}
	return &opBuiltInJsonSchema{
		boolResult: boolResult,
		fnName:     name,
	}
}

func newOpBuiltInJsonSchemaValid() scalarOp {
	op := newOpBuiltInJsonSchema(true)
	return scalarOp{
		Eval:     op.eval,
		Reset:    op.reset,
		Free:     op.free,
		Retained: op.retainedBytes,
	}
}

func newOpBuiltInJsonSchemaReport() scalarOp {
	op := newOpBuiltInJsonSchema(false)
	return scalarOp{
		Eval:     op.eval,
		Reset:    op.reset,
		Free:     op.free,
		Retained: op.retainedBytes,
	}
}

func (op *opBuiltInJsonSchema) reset() error {
	op.hasCached = false
	op.cachedIsStr = false
	op.cachedRaw = nil
	op.compiled = nil
	return nil
}

func (op *opBuiltInJsonSchema) free() error {
	return op.reset()
}

func (op *opBuiltInJsonSchema) retainedBytes() uint64 {
	if !op.hasCached || op.compiled == nil {
		return 0
	}
	return uint64(cap(op.cachedRaw) + op.compiled.EstimatedBytes())
}

func (op *opBuiltInJsonSchema) compileOrReuseConst(ctx context.Context, schemaBytes []byte, schemaIsStr bool) (*jsonschema.CompiledSchema, error) {
	return op.compileOrReuseConstWithDecoder(ctx, schemaBytes, schemaIsStr, selectJsonSchemaDecoder(schemaIsStr))
}

func (op *opBuiltInJsonSchema) compileOrReuseConstWithDecoder(
	ctx context.Context,
	schemaBytes []byte,
	schemaIsStr bool,
	decodeSchema jsonSchemaInputDecoder,
) (*jsonschema.CompiledSchema, error) {
	if op.hasCached && op.cachedIsStr == schemaIsStr && bytes.Equal(op.cachedRaw, schemaBytes) {
		op.compileHits++
		return op.compiled, nil
	}
	schemaBJ, err := decodeSchema(ctx, schemaBytes, op.fnName)
	if err != nil {
		return nil, err
	}
	compiled, err := compileByteJsonDraft4Schema(ctx, op.fnName, schemaBJ)
	if err != nil {
		return nil, err
	}
	op.compiles++

	// Decision D5 cache admission cap: raw <= 1 MiB AND raw + compiled <= 4 MiB.
	if len(schemaBytes) <= jsonSchemaCacheMaxRawBytes &&
		len(schemaBytes)+compiled.EstimatedBytes() <= jsonSchemaCacheMaxTotalBytes {
		op.cachedRaw = make([]byte, len(schemaBytes))
		copy(op.cachedRaw, schemaBytes)
		op.cachedIsStr = schemaIsStr
		op.compiled = compiled
		op.hasCached = true
	} else {
		_ = op.reset()
	}
	return compiled, nil
}

func (op *opBuiltInJsonSchema) eval(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	if err := proc.Ctx.Err(); err != nil {
		return err
	}
	if length == 0 {
		return nil
	}
	result.UseOptFunctionParamFrame(2)

	// Resolve all batch-invariant argument representation, constness, and result
	// form decisions once before entering any vector loop.
	schemaIsStr := ivecs[0].GetType().Oid.IsMySQLString()
	decodeSchema := selectJsonSchemaDecoder(schemaIsStr)
	decodeDoc := selectJsonDocDecoder(ivecs[1].GetType().Oid.IsMySQLString())
	schemaIsConst := ivecs[0].IsConst()

	var err error
	if op.boolResult {
		if schemaIsConst {
			err = op.evalBoolConstSchema(ivecs, result, proc, length, schemaIsStr, decodeSchema, decodeDoc)
		} else {
			err = op.evalBoolDynamicSchema(ivecs, result, proc, length, decodeSchema, decodeDoc)
		}
	} else {
		if schemaIsConst {
			err = op.evalReportConstSchema(ivecs, result, proc, length, schemaIsStr, decodeSchema, decodeDoc)
		} else {
			err = op.evalReportDynamicSchema(ivecs, result, proc, length, decodeSchema, decodeDoc)
		}
	}
	if err != nil {
		return err
	}
	return proc.Ctx.Err()
}

func (op *opBuiltInJsonSchema) evalBoolConstSchema(
	ivecs []*vector.Vector,
	result vector.FunctionResultWrapper,
	proc *process.Process,
	length int,
	schemaIsStr bool,
	decodeSchema, decodeDoc jsonSchemaInputDecoder,
) error {
	rs := vector.MustFunctionResult[bool](result)
	p1 := vector.OptGetBytesParamFromWrapper(rs, 0, ivecs[0])
	p2 := vector.OptGetBytesParamFromWrapper(rs, 1, ivecs[1])

	schemaBytes, schemaNull := p1.GetStrValue(0)
	docHasNull := ivecs[1].HasNull()
	if schemaNull || ivecs[1].IsConstNull() || (docHasNull && !hasEvaluableJsonSchemaDoc(p2, length)) {
		for i := uint64(0); i < uint64(length); i++ {
			rs.AppendMustNull()
		}
		return nil
	}
	compiled, err := op.compileOrReuseConstWithDecoder(proc.Ctx, schemaBytes, schemaIsStr, decodeSchema)
	if err != nil {
		return err
	}

	batchRegex := newJsonSchemaRegexEvalCtx()
	defer batchRegex.Close()

	if !docHasNull {
		for i := uint64(0); i < uint64(length); i++ {
			docBytes, _ := p2.GetStrValue(i)
			res, err := op.validateCompiledDoc(proc.Ctx, compiled, docBytes, decodeDoc, false, batchRegex)
			if err != nil {
				return err
			}
			rs.AppendMustValue(res.Valid)
		}
		return nil
	}

	for i := uint64(0); i < uint64(length); i++ {
		if err := proc.Ctx.Err(); err != nil {
			return err
		}
		docBytes, null2 := p2.GetStrValue(i)
		if null2 {
			rs.AppendMustNull()
			continue
		}
		res, err := op.validateCompiledDoc(proc.Ctx, compiled, docBytes, decodeDoc, false, batchRegex)
		if err != nil {
			return err
		}
		rs.AppendMustValue(res.Valid)
	}
	return nil
}

func (op *opBuiltInJsonSchema) evalBoolDynamicSchema(
	ivecs []*vector.Vector,
	result vector.FunctionResultWrapper,
	proc *process.Process,
	length int,
	decodeSchema, decodeDoc jsonSchemaInputDecoder,
) error {
	rs := vector.MustFunctionResult[bool](result)
	p1 := vector.OptGetBytesParamFromWrapper(rs, 0, ivecs[0])
	p2 := vector.OptGetBytesParamFromWrapper(rs, 1, ivecs[1])

	if ivecs[0].IsConstNull() || ivecs[1].IsConstNull() {
		for i := uint64(0); i < uint64(length); i++ {
			rs.AppendMustNull()
		}
		return nil
	}

	batchRegex := newJsonSchemaRegexEvalCtx()
	defer batchRegex.Close()

	if !ivecs[0].HasNull() && !ivecs[1].HasNull() {
		for i := uint64(0); i < uint64(length); i++ {
			schemaBytes, _ := p1.GetStrValue(i)
			docBytes, _ := p2.GetStrValue(i)
			res, err := op.validateDynamicRow(proc.Ctx, schemaBytes, docBytes, decodeSchema, decodeDoc, false, batchRegex)
			if err != nil {
				return err
			}
			rs.AppendMustValue(res.Valid)
		}
		return nil
	}

	for i := uint64(0); i < uint64(length); i++ {
		if err := proc.Ctx.Err(); err != nil {
			return err
		}
		schemaBytes, null1 := p1.GetStrValue(i)
		docBytes, null2 := p2.GetStrValue(i)
		if null1 || null2 {
			rs.AppendMustNull()
			continue
		}
		res, err := op.validateDynamicRow(proc.Ctx, schemaBytes, docBytes, decodeSchema, decodeDoc, false, batchRegex)
		if err != nil {
			return err
		}
		rs.AppendMustValue(res.Valid)
	}
	return nil
}

func (op *opBuiltInJsonSchema) evalReportConstSchema(
	ivecs []*vector.Vector,
	result vector.FunctionResultWrapper,
	proc *process.Process,
	length int,
	schemaIsStr bool,
	decodeSchema, decodeDoc jsonSchemaInputDecoder,
) error {
	rs := vector.MustFunctionResult[types.Varlena](result)
	p1 := vector.OptGetBytesParamFromWrapper(rs, 0, ivecs[0])
	p2 := vector.OptGetBytesParamFromWrapper(rs, 1, ivecs[1])

	schemaBytes, schemaNull := p1.GetStrValue(0)
	docHasNull := ivecs[1].HasNull()
	if schemaNull || ivecs[1].IsConstNull() || (docHasNull && !hasEvaluableJsonSchemaDoc(p2, length)) {
		for i := uint64(0); i < uint64(length); i++ {
			rs.AppendMustNullForBytesResult()
		}
		return nil
	}
	compiled, err := op.compileOrReuseConstWithDecoder(proc.Ctx, schemaBytes, schemaIsStr, decodeSchema)
	if err != nil {
		return err
	}

	batchRegex := newJsonSchemaRegexEvalCtx()
	defer batchRegex.Close()

	if !docHasNull {
		for i := uint64(0); i < uint64(length); i++ {
			docBytes, _ := p2.GetStrValue(i)
			res, err := op.validateCompiledDoc(proc.Ctx, compiled, docBytes, decodeDoc, true, batchRegex)
			if err != nil {
				return err
			}
			report, err := buildNativeSchemaValidationReport(res)
			if err != nil {
				return err
			}
			if err := rs.AppendByteJson(report, false); err != nil {
				return err
			}
		}
		return nil
	}

	for i := uint64(0); i < uint64(length); i++ {
		if err := proc.Ctx.Err(); err != nil {
			return err
		}
		docBytes, null2 := p2.GetStrValue(i)
		if null2 {
			rs.AppendMustNullForBytesResult()
			continue
		}
		res, err := op.validateCompiledDoc(proc.Ctx, compiled, docBytes, decodeDoc, true, batchRegex)
		if err != nil {
			return err
		}
		report, err := buildNativeSchemaValidationReport(res)
		if err != nil {
			return err
		}
		if err := rs.AppendByteJson(report, false); err != nil {
			return err
		}
	}
	return nil
}

func (op *opBuiltInJsonSchema) evalReportDynamicSchema(
	ivecs []*vector.Vector,
	result vector.FunctionResultWrapper,
	proc *process.Process,
	length int,
	decodeSchema, decodeDoc jsonSchemaInputDecoder,
) error {
	rs := vector.MustFunctionResult[types.Varlena](result)
	p1 := vector.OptGetBytesParamFromWrapper(rs, 0, ivecs[0])
	p2 := vector.OptGetBytesParamFromWrapper(rs, 1, ivecs[1])

	if ivecs[0].IsConstNull() || ivecs[1].IsConstNull() {
		for i := uint64(0); i < uint64(length); i++ {
			rs.AppendMustNullForBytesResult()
		}
		return nil
	}

	batchRegex := newJsonSchemaRegexEvalCtx()
	defer batchRegex.Close()

	if !ivecs[0].HasNull() && !ivecs[1].HasNull() {
		for i := uint64(0); i < uint64(length); i++ {
			schemaBytes, _ := p1.GetStrValue(i)
			docBytes, _ := p2.GetStrValue(i)
			res, err := op.validateDynamicRow(proc.Ctx, schemaBytes, docBytes, decodeSchema, decodeDoc, true, batchRegex)
			if err != nil {
				return err
			}
			report, err := buildNativeSchemaValidationReport(res)
			if err != nil {
				return err
			}
			if err := rs.AppendByteJson(report, false); err != nil {
				return err
			}
		}
		return nil
	}

	for i := uint64(0); i < uint64(length); i++ {
		if err := proc.Ctx.Err(); err != nil {
			return err
		}
		schemaBytes, null1 := p1.GetStrValue(i)
		docBytes, null2 := p2.GetStrValue(i)
		if null1 || null2 {
			rs.AppendMustNullForBytesResult()
			continue
		}
		res, err := op.validateDynamicRow(proc.Ctx, schemaBytes, docBytes, decodeSchema, decodeDoc, true, batchRegex)
		if err != nil {
			return err
		}
		report, err := buildNativeSchemaValidationReport(res)
		if err != nil {
			return err
		}
		if err := rs.AppendByteJson(report, false); err != nil {
			return err
		}
	}
	return nil
}

func (op *opBuiltInJsonSchema) validateDynamicRow(
	ctx context.Context,
	schemaBytes, docBytes []byte,
	decodeSchema, decodeDoc jsonSchemaInputDecoder,
	needReport bool,
	batchRegex *jsonSchemaRegexEvalCtx,
) (jsonschema.ValidationResult, error) {
	if err := ctx.Err(); err != nil {
		return jsonschema.ValidationResult{}, err
	}
	schemaBJ, err := decodeSchema(ctx, schemaBytes, op.fnName)
	if err != nil {
		return jsonschema.ValidationResult{}, err
	}
	compiled, err := compileByteJsonDraft4Schema(ctx, op.fnName, schemaBJ)
	if err != nil {
		return jsonschema.ValidationResult{}, err
	}
	op.compiles++
	return op.validateCompiledDoc(ctx, compiled, docBytes, decodeDoc, needReport, batchRegex)
}

func (op *opBuiltInJsonSchema) validateCompiledDoc(
	ctx context.Context,
	compiled *jsonschema.CompiledSchema,
	docBytes []byte,
	decodeDoc jsonSchemaInputDecoder,
	needReport bool,
	batchRegex *jsonSchemaRegexEvalCtx,
) (jsonschema.ValidationResult, error) {
	if err := ctx.Err(); err != nil {
		return jsonschema.ValidationResult{}, err
	}
	docBJ, err := decodeDoc(ctx, docBytes, op.fnName)
	if err != nil {
		return jsonschema.ValidationResult{}, err
	}
	docVal, err := makeByteJsonValue(docBJ)
	if err != nil {
		return jsonschema.ValidationResult{}, moerr.NewInvalidArg(ctx, op.fnName, err.Error())
	}

	res, err := compiled.Validate(ctx, docVal, needReport, batchRegex)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return jsonschema.ValidationResult{}, ctxErr
	}
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return jsonschema.ValidationResult{}, err
		}
		var moErr *moerr.Error
		if errors.As(err, &moErr) {
			return jsonschema.ValidationResult{}, err
		}
		return jsonschema.ValidationResult{}, moerr.NewInvalidArg(ctx, op.fnName, err.Error())
	}
	return res, nil
}
