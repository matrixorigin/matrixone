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

package jsonschema

import (
	"bytes"
	"context"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function/internal/regexp2"
	"github.com/stretchr/testify/require"
)

// goValue is a test-only pure-Go implementation of Value that preserves the
// exact MySQL/ByteJson numeric classification and sorted unique object keys.
type goValue struct {
	kind  Kind
	b     bool
	i     int64
	u     uint64
	f     float64
	str   []byte
	elems []*goValue
	props []goMember
	size  int
}

type goMember struct {
	key []byte
	val *goValue
}

func (v *goValue) Kind() Kind                     { return v.kind }
func (v *goValue) Bool() bool                     { return v.b }
func (v *goValue) Int64() int64                   { return v.i }
func (v *goValue) Uint64() uint64                 { return v.u }
func (v *goValue) Float64() float64               { return v.f }
func (v *goValue) StringScratchBytes() int        { return 0 }
func (v *goValue) StringBytes() ([]byte, error)   { return v.str, nil }
func (v *goValue) ArrayLen() int                  { return len(v.elems) }
func (v *goValue) ArrayElem(i int) (Value, error) { return v.elems[i], nil }
func (v *goValue) ObjectLen() int                 { return len(v.props) }
func (v *goValue) ObjectKey(i int) []byte         { return v.props[i].key }
func (v *goValue) ObjectVal(i int) (Value, error) { return v.props[i].val, nil }
func (v *goValue) ByteSize() int                  { return v.size }

func (v *goValue) ObjectLookup(key []byte) (Value, bool, error) {
	idx := sort.Search(len(v.props), func(i int) bool {
		return bytes.Compare(v.props[i].key, key) >= 0
	})
	if idx < len(v.props) && bytes.Equal(v.props[idx].key, key) {
		return v.props[idx].val, true, nil
	}
	return nil, false, nil
}

func parseTestJSON(t testing.TB, raw string) *goValue {
	t.Helper()
	v, err := parseTestJSONErr(raw)
	require.NoError(t, err, "invalid JSON: %s", raw)
	return v
}

func parseTestJSONErr(raw string) (*goValue, error) {
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.UseNumber()
	var anyVal any
	if err := dec.Decode(&anyVal); err != nil {
		return nil, err
	}
	return anyToGoValue(anyVal, len(raw))
}

func anyToGoValue(v any, approxSize int) (*goValue, error) {
	switch x := v.(type) {
	case nil:
		return &goValue{kind: KindNull, size: 1}, nil
	case bool:
		return &goValue{kind: KindBool, b: x, size: 1}, nil
	case json.Number:
		return parseTestNumber(string(x))
	case string:
		b := []byte(x)
		return &goValue{kind: KindString, str: b, size: len(b) + 8}, nil
	case []any:
		elems := make([]*goValue, len(x))
		sz := 16
		for i, item := range x {
			cv, err := anyToGoValue(item, 0)
			if err != nil {
				return nil, err
			}
			elems[i] = cv
			sz += cv.size
		}
		if approxSize > sz {
			sz = approxSize
		}
		return &goValue{kind: KindArray, elems: elems, size: sz}, nil
	case map[string]any:
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		props := make([]goMember, len(keys))
		sz := 16
		for i, k := range keys {
			cv, err := anyToGoValue(x[k], 0)
			if err != nil {
				return nil, err
			}
			kb := []byte(k)
			props[i] = goMember{key: kb, val: cv}
			sz += len(kb) + cv.size
		}
		if approxSize > sz {
			sz = approxSize
		}
		return &goValue{kind: KindObject, props: props, size: sz}, nil
	default:
		return nil, sentinelError("unsupported JSON value")
	}
}

func parseTestNumber(s string) (*goValue, error) {
	if strings.ContainsAny(s, "Ee.") {
		f, err := strconv.ParseFloat(s, 64)
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return nil, sentinelError("invalid float64")
		}
		return &goValue{kind: KindFloat64, f: f, size: 8}, nil
	}
	if i, err := strconv.ParseInt(s, 10, 64); err == nil {
		return &goValue{kind: KindInt64, i: i, size: 8}, nil
	}
	if u, err := strconv.ParseUint(s, 10, 64); err == nil {
		return &goValue{kind: KindUint64, u: u, size: 8}, nil
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return nil, sentinelError("invalid number")
	}
	return &goValue{kind: KindFloat64, f: f, size: 8}, nil
}

// testTier2Compiler supports both Tier 1 (stdlib RE2) and Tier 2 (internal/regexp2)
// inside pure-Go tests (zero CGo).
type testTier2Compiler struct{}

type testRegexp2Matcher struct {
	re *regexp2.Regexp
}

func (m *testRegexp2Matcher) Match(ctx context.Context, _ RegexEvalContext, subject []byte) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	return m.re.MatchRunes([]rune(string(subject)))
}

func (testTier2Compiler) CompileRegex(translated string, tier RegexTier) (RegexMatcher, int, error) {
	if tier == RegexTier1 {
		return DefaultRegexCompiler{}.CompileRegex(translated, tier)
	}
	re, err := regexp2.Compile(strings.Clone(translated), regexp2.ECMAScript)
	if err != nil {
		return nil, 0, err
	}
	re.MatchTimeout = time.Second
	return &testRegexp2Matcher{re: re}, 512 + len(translated)*8, nil
}

type phase0GoldenFile struct {
	Meta  map[string]string `json:"meta"`
	Cases []struct {
		Name       string            `json:"name"`
		SchemaExpr string            `json:"schema_expr"`
		DocExpr    string            `json:"doc_expr"`
		Valid      map[string]string `json:"valid"`
		Report     map[string]string `json:"report"`
	} `json:"cases"`
}

func unquoteSQLTestLiteral(expr string) (string, bool) {
	if len(expr) < 2 || expr[0] != '\'' || expr[len(expr)-1] != '\'' {
		return "", false
	}
	inner := expr[1 : len(expr)-1]
	var b strings.Builder
	b.Grow(len(inner))
	for i := 0; i < len(inner); i++ {
		if inner[i] == '\\' && i+1 < len(inner) {
			i++
			b.WriteByte(inner[i])
			continue
		}
		b.WriteByte(inner[i])
	}
	return b.String(), true
}

func TestPhase0MySQL8045Golden(t *testing.T) {
	defer regexp2.StopTimeoutClock()

	raw, err := os.ReadFile(filepath.Join("testdata", "mysql8045_phase0_golden.json"))
	require.NoError(t, err)

	var gf phase0GoldenFile
	require.NoError(t, json.Unmarshal(raw, &gf))
	require.NotEmpty(t, gf.Meta["ok"], "expected clean MySQL 8.0.45 metadata in golden file")
	require.GreaterOrEqual(t, len(gf.Cases), 230)

	// Explicitly documented intentional deviations per design doc D7, Q-Boundary & §1.2.
	intentionalDeviations := map[string]string{
		// D7: MatrixOne preserves existing $ref safety contract (non-string $ref keeps siblings;
		// missing/empty/cycle return errors instead of silent typeless).
		"ref_nonstring_int_root":  "D7: non-string $ref ignored while siblings stay active",
		"ref_nonstring_null_root": "D7: non-string $ref ignored while siblings stay active",
		"ref_nonstring_bool_root": "D7: non-string $ref ignored while siblings stay active",
		"ref_nonstring_nested":    "D7: non-string $ref ignored while siblings stay active",
		"ref_missing_target":      "D7: missing local $ref returns ErrInvalidArg",
		"ref_empty_str":           "D7: empty $ref returns ErrNotSupported",
		"ref_self_cycle":          "D7: cyclic $ref returns ErrInvalidArg",
		"ref_def_cycle":           "D7: cyclic $ref returns ErrInvalidArg",
		// Q-Boundary: 4 un-replicated RapidJSON historical quirks (clean Draft 4 instead).
		"patprop_addprop_schema_match_str":  "Q-Boundary: standard Draft 4 patternProperties (no OR-fallback to additionalProperties)",
		"req_default_nonempty_str":          "Q-Boundary: standard Draft 4 required (non-empty string default does not waive)",
		"req_default_via_ref":               "Q-Boundary: standard Draft 4 required (non-empty string default does not waive)",
		"items_empty_tuple_additems_false":  "Q-Boundary: standard Draft 4 empty tuple + additionalItems:false rejects [1]",
		"items_empty_tuple_additems_schema": "Q-Boundary: standard Draft 4 empty tuple + additionalItems schema validates [1]",
		"swagger_2_0_not":                   "Q-Boundary: no Swagger 2.0 dialect switch",
		"openapi_3_0_nullable":              "Q-Boundary: no OpenAPI 3.0 dialect switch",
		// §1.2 Intentional MO deviations.
		"order_keys_text_b_aa":      "MO ByteJson sorts keys lexicographically (aa before b)",
		"dup_key_doc_type_text":     "MO ByteJson deduplicates duplicate keys keeping last value",
		"dup_key_doc_maxprop_text":  "MO ByteJson deduplicates duplicate keys keeping last value",
		"dup_key_schema_type":       "MO ByteJson deduplicates schema keys keeping last value",
		"dup_key_schema_type_str":   "MO ByteJson deduplicates schema keys keeping last value",
		"fail_before_bad_json_tail": "MO parses entire JSON document before validation",
		"re_dot_e_acute":            "MO matches Unicode code points (Draft 4), not UTF-8 bytes",
	}

	ctx := context.Background()
	verified := 0

	for _, tc := range gf.Cases {
		if _, skip := intentionalDeviations[tc.Name]; skip {
			continue
		}
		schemaStr, okS := unquoteSQLTestLiteral(tc.SchemaExpr)
		docStr, okD := unquoteSQLTestLiteral(tc.DocExpr)
		if !okS || !okD {
			// SQL expression inputs (CAST DECIMAL / NULL / REPEAT) are covered in adapter tests.
			continue
		}

		// Handle external $ref error case explicitly.
		if tc.Name == "ref_external" {
			sv := parseTestJSON(t, schemaStr)
			_, err := Compile(ctx, "json_schema_valid", sv, testTier2Compiler{})
			require.Error(t, err, tc.Name)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), tc.Name)
			verified++
			continue
		}

		sv := parseTestJSON(t, schemaStr)
		dv := parseTestJSON(t, docStr)

		compiled, err := Compile(ctx, "json_schema_valid", sv, testTier2Compiler{})
		require.NoError(t, err, "compile failed for %s (schema=%s)", tc.Name, schemaStr)

		wantValidStr, hasValid := tc.Valid["ok"]
		require.True(t, hasValid, "unexpected error in golden %s: %v", tc.Name, tc.Valid)
		wantValid := wantValidStr == "1"

		// Check bool path (needReport=false)
		resBool, err := compiled.Validate(ctx, dv, false, nil)
		require.NoError(t, err, tc.Name)
		require.Equal(t, wantValid, resBool.Valid, "case=%s schema=%s doc=%s", tc.Name, schemaStr, docStr)

		// Check report path (needReport=true)
		resRep, err := compiled.Validate(ctx, dv, true, nil)
		require.NoError(t, err, tc.Name)
		require.Equal(t, wantValid, resRep.Valid, "case=%s", tc.Name)

		if !wantValid {
			var wantRep map[string]any
			require.NoError(t, json.Unmarshal([]byte(tc.Report["ok"]), &wantRep), tc.Name)
			require.NotNil(t, resRep.Err, tc.Name)
			require.Equal(t, wantRep["schema-failed-keyword"], resRep.Err.Keyword, "keyword mismatch on %s", tc.Name)
			require.Equal(t, wantRep["schema-location"], resRep.Err.SchemaLocation, "schema-location mismatch on %s", tc.Name)
			require.Equal(t, wantRep["document-location"], resRep.Err.DocumentLocation, "document-location mismatch on %s", tc.Name)
			require.Equal(t, wantRep["reason"], resRep.Err.Reason(), "reason mismatch on %s", tc.Name)
		}
		verified++
	}
	require.GreaterOrEqual(t, verified, 200, "expected >=200 golden cases verified against MySQL 8.0.45")
}

func TestIntentionalDeviationsBehavior(t *testing.T) {
	ctx := context.Background()

	t.Run("D7 ref errors and non-string siblings", func(t *testing.T) {
		// Non-string $ref keeps sibling keywords active.
		sv := parseTestJSON(t, `{"$ref":1,"type":"string"}`)
		compiled, err := Compile(ctx, "json_schema_valid", sv, testTier2Compiler{})
		require.NoError(t, err)
		res, err := compiled.Validate(ctx, parseTestJSON(t, `1`), true, nil)
		require.NoError(t, err)
		require.False(t, res.Valid)
		require.Equal(t, "type", res.Err.Keyword)

		// Empty string $ref -> ErrNotSupported.
		_, err = Compile(ctx, "json_schema_valid", parseTestJSON(t, `{"$ref":""}`), testTier2Compiler{})
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported))

		// Missing target -> ErrInvalidArg.
		_, err = Compile(ctx, "json_schema_valid", parseTestJSON(t, `{"$ref":"#/nope"}`), testTier2Compiler{})
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidArg))

		// Cycle -> ErrInvalidArg.
		_, err = Compile(ctx, "json_schema_valid", parseTestJSON(t, `{"$ref":"#"}`), testTier2Compiler{})
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidArg))
	})

	t.Run("Q-Boundary clean Draft 4", func(t *testing.T) {
		// items:[] + additionalItems:false rejects [1].
		compiled, err := Compile(ctx, "json_schema_valid", parseTestJSON(t, `{"items":[],"additionalItems":false}`), testTier2Compiler{})
		require.NoError(t, err)
		res, err := compiled.Validate(ctx, parseTestJSON(t, `[1]`), true, nil)
		require.NoError(t, err)
		require.False(t, res.Valid)
		require.Equal(t, "additionalItems", res.Err.Keyword)
		require.Equal(t, "#/0", res.Err.DocumentLocation)

		// required with string default still requires property.
		compiled, err = Compile(ctx, "json_schema_valid", parseTestJSON(t, `{"properties":{"a":{"type":"string","default":"x"}},"required":["a"]}`), testTier2Compiler{})
		require.NoError(t, err)
		res, err = compiled.Validate(ctx, parseTestJSON(t, `{}`), true, nil)
		require.NoError(t, err)
		require.False(t, res.Valid)
		require.Equal(t, "required", res.Err.Keyword)
	})
}

func TestCompiledSchemaBufferMutationAntiUAF(t *testing.T) {
	ctx := context.Background()
	schemaVal := parseTestJSON(t, `{"type":"object","properties":{"id":{"enum":[9007199254740993,{"k":"secret"}]}},"required":["id"]}`)
	compiled, err := Compile(ctx, "json_schema_valid", schemaVal, testTier2Compiler{})
	require.NoError(t, err)

	// Mutate every byte slice inside the input Value after Compile().
	var corrupt func(v *goValue)
	corrupt = func(v *goValue) {
		for i := range v.str {
			v.str[i] = 'X'
		}
		for _, e := range v.elems {
			corrupt(e)
		}
		for _, p := range v.props {
			for i := range p.key {
				p.key[i] = 'Z'
			}
			corrupt(p.val)
		}
	}
	corrupt(schemaVal)

	res1, err := compiled.Validate(ctx, parseTestJSON(t, `{"id":9007199254740993}`), true, nil)
	require.NoError(t, err)
	require.True(t, res1.Valid)

	res2, err := compiled.Validate(ctx, parseTestJSON(t, `{"id":{"k":"secret"}}`), true, nil)
	require.NoError(t, err)
	require.True(t, res2.Valid)

	res3, err := compiled.Validate(ctx, parseTestJSON(t, `{"id":9007199254740992}`), true, nil)
	require.NoError(t, err)
	require.False(t, res3.Valid)
	require.Equal(t, "enum", res3.Err.Keyword)
	require.Equal(t, "#/properties/id", res3.Err.SchemaLocation)
	require.Equal(t, "#/id", res3.Err.DocumentLocation)
}

func TestHashCollisionExactVerification(t *testing.T) {
	ctx := context.Background()
	// Build a schema with enum and force colliding buckets manually to prove
	// valuesEqual always resolves collisions without false positives.
	compiled, err := Compile(ctx, "json_schema_valid", parseTestJSON(t, `{"enum":[9007199254740993]}`), nil)
	require.NoError(t, err)

	// Force-insert a synthetic collision under the hash of 9007199254740992 pointing at index 0 (9007199254740993).
	docVal := parseTestJSON(t, `9007199254740992`)
	h, err := hashValue(ctx, docVal, 1, nil)
	require.NoError(t, err)
	compiled.root.enumIndex[h] = append(compiled.root.enumIndex[h], 0)

	res, err := compiled.Validate(ctx, docVal, true, nil)
	require.NoError(t, err)
	require.False(t, res.Valid)
	require.Equal(t, "enum", res.Err.Keyword)
}

func TestRefPreflightDepthAndExpansionBudgets(t *testing.T) {
	ctx := context.Background()

	// Acyclic diamond of depth 16 exceeds MaxExpandedWork (65536).
	var defs strings.Builder
	defs.WriteString(`{"$ref":"#/definitions/d16","definitions":{"d0":{"type":"integer"}`)
	for i := 1; i <= 16; i++ {
		prev := strconv.Itoa(i - 1)
		cur := strconv.Itoa(i)
		defs.WriteString(`,"d` + cur + `":{"allOf":[{"$ref":"#/definitions/d` + prev + `"},{"$ref":"#/definitions/d` + prev + `"}]}`)
	}
	defs.WriteString(`}}`)
	_, _, err := CompileWithStats(ctx, "json_schema_valid", parseTestJSON(t, defs.String()), nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), ErrReasonExpansionWork)

	// Depth 14 diamond is within budget and compiles cleanly via DAG sharing.
	var defsOK strings.Builder
	defsOK.WriteString(`{"$ref":"#/definitions/d14","definitions":{"d0":{"type":"integer"}`)
	for i := 1; i <= 14; i++ {
		prev := strconv.Itoa(i - 1)
		cur := strconv.Itoa(i)
		defsOK.WriteString(`,"d` + cur + `":{"allOf":[{"$ref":"#/definitions/d` + prev + `"},{"$ref":"#/definitions/d` + prev + `"}]}`)
	}
	defsOK.WriteString(`}}`)
	compiled, stats, err := CompileWithStats(ctx, "json_schema_valid", parseTestJSON(t, defsOK.String()), nil)
	require.NoError(t, err)
	require.Greater(t, stats.NodeVisits, 0)
	require.Less(t, compiled.nodeCount, 200, "DAG sharing should avoid exponential node compilation")
	res, err := compiled.Validate(ctx, parseTestJSON(t, `1`), false, nil)
	require.NoError(t, err)
	require.True(t, res.Valid)
}

func TestCancellationDuringCompileAndValidate(t *testing.T) {
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := Compile(canceledCtx, "json_schema_valid", parseTestJSON(t, `{"type":"integer"}`), nil)
	require.ErrorIs(t, err, context.Canceled)

	compiled, err := Compile(context.Background(), "json_schema_valid", parseTestJSON(t, `{"type":"integer"}`), nil)
	require.NoError(t, err)
	_, err = compiled.Validate(canceledCtx, parseTestJSON(t, `1`), false, nil)
	require.ErrorIs(t, err, context.Canceled)
}

func TestRegexPOSIXClasses(t *testing.T) {
	defer regexp2.StopTimeoutClock()
	for _, tc := range []struct{ class, match, miss string }{
		{"d", "3", "a"}, {"W", "_", "!"}, {"s", "\v", "_"},
		{"AlNuM", "3", "_"}, {"ALPHA", "z", "1"}, {"blank", "\t", "\n"},
		{"cntrl", "\x7f", " "}, {"DiGiT", "5", "x"}, {"graph", "!", " "},
		{"lower", "a", "A"}, {"print", " ", "\n"}, {"punct", "]", "a"},
		{"SPACE", "\r", "x"}, {"upper", "A", "a"}, {"Xdigit", "F", "g"},
	} {
		for _, prefix := range []string{"", "(?=[\\s\\S])"} {
			pat := "^" + prefix + "[[:" + tc.class + ":]]$"
			tr := TranslateMySQLRegex(pat)
			status, tier := RegexStatusValidTier1, RegexTier1
			if prefix != "" {
				status, tier = RegexStatusValidTier2, RegexTier2
			}
			require.Equal(t, status, tr.Status, pat)
			m, _, err := testTier2Compiler{}.CompileRegex(tr.Translated, tier)
			require.NoError(t, err, pat)
			for _, subject := range []string{tc.match, tc.miss} {
				ok, err := m.Match(context.Background(), nil, []byte(subject))
				require.NoError(t, err, pat)
				require.Equal(t, subject == tc.match, ok, "%s on %q", pat, subject)
			}
		}
	}
}

func TestRegexDialectBoundaries(t *testing.T) {
	defer regexp2.StopTimeoutClock()
	ctx := context.Background()
	for _, tc := range []struct {
		pattern, subject string
		valid            bool
	}{
		{`[[:d:]]++`, "x", false},
		{`[[:d:]]++`, "12", true},
		{`a{2}{3}`, "aa", false},
		{`a{2}{3}`, "aaaaaa", true},
		{`[[.a.]]`, "a", true},
		{`[[.a.]]`, "A", false},
		{`[[.space.]]`, " ", true},
		{`[[.a.]-c]`, "b", true},
		{`[[.a.]-c]`, "d", false},
		{`[[=zero=]]`, "0", true},
		{`[[=zero=]]`, "a", false},
		{`[[:d:][.space.]]`, "x", false},
		{`\cA`, "A", true},
		{`\cA`, "cA", false},
		{`[\cA]`, "c", false},
		{`[[=a=]]`, "A", true},
		{`[[=a=]]`, "x", false},
		{`[[.ab.]]`, "x", true}, // Invalid patterns are ignored.
		{`\1(a)`, "x", true},
		{`(a\1)`, "x", true},
		{`((a)\2)`, "aa", true},
		{`((a)\2)`, "ab", false},
		{`(a)?b\1`, "b", false},
		{`(a)?b\1`, "aba", true},
		{`(a*)b\1`, "b", true},
		{`(?:(a)|b)\1`, "b", false},
		{`(?:(a)|b)\1`, "aa", true},
		{`(?!(a))b\1`, "b", false},
		{`(?=(a))\1`, "a", true},
		{`(a)?b\1+`, "b", false},
		{`(a)?b\1*`, "b", true},
		{`(a)?b\1+`, "abaa", true},
		{`(a)?(b)\2\1`, "bb", false},
		{`(a)?(b)\2\1`, "abba", true},
		{`a{20}{50}`, strings.Repeat("a", 1000), true},
		{`a{7}{143}`, strings.Repeat("a", 1001), true},
		{`a{32}{32}`, strings.Repeat("a", 1024), true},
		{`a{0032}{0032}`, "b", false},
		{`(?:a{0032}){0032}`, strings.Repeat("a", 1024), true},
		{`(a{32}){32}`, strings.Repeat("a", 1023), false},
	} {
		for _, prefix := range []string{"", "(?=.)"} {
			pat := "^" + prefix + tc.pattern + "$"
			raw, err := json.Marshal(map[string]string{"pattern": pat})
			require.NoError(t, err)
			compiled, err := Compile(ctx, "json_schema_valid", parseTestJSON(t, string(raw)), testTier2Compiler{})
			require.NoError(t, err, pat)
			for _, report := range []bool{false, true} {
				res, err := compiled.Validate(ctx, parseTestJSON(t, strconv.Quote(tc.subject)), report, nil)
				require.NoError(t, err, pat)
				require.Equal(t, tc.valid, res.Valid, "%s on %q", pat, tc.subject)
				require.Equal(t, !tc.valid, res.Err != nil, pat)
				if report && !tc.valid {
					require.Equal(t, ValidationError{Keyword: "pattern", SchemaLocation: "#", DocumentLocation: "#"}, *res.Err, pat)
				}
			}
		}
	}
}

func TestRegexECMATranslation(t *testing.T) {
	defer regexp2.StopTimeoutClock()

	for _, tc := range []struct {
		pat      string
		wantTier RegexStatus
	}{
		{`^[a-z]+$`, RegexStatusValidTier1},
		{`[[:alpha:]]`, RegexStatusValidTier1},
		{`[^[:d:][:Alpha:]_]`, RegexStatusValidTier1},
		{`[[:w:]-]`, RegexStatusValidTier1},
		{`[[:word:]]`, RegexStatusSyntaxInvalid},
		{`[[:ascii:]]`, RegexStatusSyntaxInvalid},
		{`[[:^digit:]]`, RegexStatusSyntaxInvalid},
		{`[[:blanK:]]`, RegexStatusSyntaxInvalid},
		{`[[:alpha:]-z]`, RegexStatusSyntaxInvalid},
		{`[0-[:digit:]]`, RegexStatusSyntaxInvalid},
		{`[a-[.c.]]`, RegexStatusSyntaxInvalid},
		{`[[=a=]-z]`, RegexStatusSyntaxInvalid},
		{`[[.0.]]`, RegexStatusSyntaxInvalid},
		{`\1(a)`, RegexStatusSyntaxInvalid},
		{`(a\1)`, RegexStatusSyntaxInvalid},
		{`\c`, RegexStatusSyntaxInvalid},
		{"a" + strings.Repeat("+", maxRegexASTDepth+1), RegexStatusBudgetExceeded},
		{`\u0041`, RegexStatusValidTier1},
		{`\cA`, RegexStatusValidTier1},
		{`[^]`, RegexStatusValidTier1},
		{`[]`, RegexStatusValidTier1},
		{`[a-z-[aeiou]]`, RegexStatusValidTier1},
		{`(?=a)a`, RegexStatusValidTier2},
		{`(?!z)z`, RegexStatusValidTier2},
		{`(a)\1`, RegexStatusValidTier2},
		{`a{1001}`, RegexStatusValidTier2},
		{`a{20}{50}`, RegexStatusValidTier1},
		{`a{7}{143}`, RegexStatusValidTier2},
		{`a{0032}{0032}`, RegexStatusValidTier2},
		{`(?:a{32}){32}`, RegexStatusValidTier2},
		{`(a{32}){32}`, RegexStatusValidTier2},
		{`(?:a{20}b{20}){50}`, RegexStatusValidTier1},
		{`(?:a{20}|b{21}){50}`, RegexStatusValidTier2},
		{`(?:a{1,21}b){50}`, RegexStatusValidTier2},
		{`(?:a{21,}){50}`, RegexStatusValidTier2},
		{`a{1000}{0}{1000}`, RegexStatusValidTier1},
		{`a` + strings.Repeat(`{1000}`, 10), RegexStatusValidTier2},
		{`(?<=a)b`, RegexStatusSyntaxInvalid},
		{`(?<!a)b`, RegexStatusSyntaxInvalid},
		{`(?<n>a)`, RegexStatusSyntaxInvalid},
		{`(?i)a`, RegexStatusSyntaxInvalid},
		{`(?>a)`, RegexStatusSyntaxInvalid},
		{`(?P<n>a)`, RegexStatusSyntaxInvalid},
		{`{foo}`, RegexStatusSyntaxInvalid},
		{`a{,2}`, RegexStatusSyntaxInvalid},
		{`\p{L}`, RegexStatusSyntaxInvalid},
		{`\P{2}`, RegexStatusValidTier1},
		{`[\1]`, RegexStatusSyntaxInvalid},
		{`[\B]`, RegexStatusSyntaxInvalid},
		{`\00\07\08\09`, RegexStatusValidTier1},
		{`[`, RegexStatusSyntaxInvalid},
		{`a{200000}`, RegexStatusBudgetExceeded},
	} {
		tr := TranslateMySQLRegex(tc.pat)
		require.Equal(t, tc.wantTier, tr.Status, "pattern=%q translated=%q", tc.pat, tr.Translated)
	}
}

func FuzzValidate(f *testing.F) {
	f.Add(`{"type":"object","properties":{"a":{"type":"integer","minimum":0}},"required":["a"]}`, `{"a":1}`)
	f.Add(`{"enum":[9007199254740992,9007199254740993]}`, `9007199254740993`)
	f.Add(`{"uniqueItems":true,"items":{"type":"number"}}`, `[1,1.0,-0.0,9007199254740992,9007199254740993]`)
	f.Add(`{"pattern":"(?=a)a","minLength":1}`, `"ab"`)
	f.Fuzz(func(t *testing.T, schemaJSON, docJSON string) {
		sv, err := parseTestJSONErr(schemaJSON)
		if err != nil {
			return
		}
		dv, err := parseTestJSONErr(docJSON)
		if err != nil {
			return
		}
		ctx := context.Background()
		compiled, err := Compile(ctx, "json_schema_valid", sv, testTier2Compiler{})
		if err != nil {
			return
		}
		r1, err1 := compiled.Validate(ctx, dv, false, nil)
		r2, err2 := compiled.Validate(ctx, dv, true, nil)
		if (err1 == nil) != (err2 == nil) {
			t.Fatalf("error mismatch: %v vs %v", err1, err2)
		}
		if err1 == nil && r1.Valid != r2.Valid {
			t.Fatalf("valid mismatch: %v vs %v", r1.Valid, r2.Valid)
		}
	})
}

func FuzzRegexTranslate(f *testing.F) {
	for _, seed := range []string{
		`^[a-z]+$`, `(?=a)a`, `(?!z)z`, `[[:alpha:]]`, `[a-z-[aeiou]]`,
		`\u0041`, `\cA`, `[^]`, `[]`, `(a)\1`, `{foo}`, `a{,2}`, `(?<=a)b`, `[`,
		`^(a)?b\1$`, `^(?:(a)|b)\1$`, `^(a*)b\1$`,
		`^a{32}{32}$`, `^(?:a{32}){32}$`, `^a{0032}{0032}$`, `^(?:a{0032}){0032}$`,
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, pat string) {
		tr := TranslateMySQLRegex(pat)
		switch tr.Status {
		case RegexStatusValidTier1:
			_, _, err := DefaultRegexCompiler{}.CompileRegex(tr.Translated, RegexTier1)
			if err != nil {
				t.Fatalf("Tier-1 RE2 failed to compile translated %q (from %q): %v", tr.Translated, pat, err)
			}
		case RegexStatusValidTier2:
			_, _, err := testTier2Compiler{}.CompileRegex(tr.Translated, RegexTier2)
			if err != nil {
				t.Fatalf("Tier-2 regexp2 failed to compile translated %q (from %q): %v", tr.Translated, pat, err)
			}
		}
	})
}

func TestOfficialDraft4Suite(t *testing.T) {
	defer regexp2.StopTimeoutClock()

	type draft4Case struct {
		Description string          `json:"description"`
		Data        json.RawMessage `json:"data"`
		Valid       bool            `json:"valid"`
	}
	type draft4Group struct {
		Description string          `json:"description"`
		Schema      json.RawMessage `json:"schema"`
		Tests       []draft4Case    `json:"tests"`
	}

	// Explicit documented MySQL 8.0.45 / MatrixOne deviations from generic IETF Draft 4.
	skipFiles := map[string]string{
		"refRemote.json":   "Non-Goal: external HTTP $ref loading is unsupported (ErrNotSupported)",
		"definitions.json": "Uses remote http://json-schema.org/draft-04/schema# meta-schema $ref",
	}
	skipGroups := map[string]string{
		"ref.json|root pointer ref":                                                  "D7: cyclic local $ref is rejected with ErrInvalidArg",
		"ref.json|Recursive references between schemas":                              "Non-Goal & D7: external/relative $ref and cyclic refs rejected",
		"ref.json|Location-independent identifier":                                   "Non-Goal: non-pointer #anchor refs are unsupported",
		"ref.json|Location-independent identifier with base URI change in subschema": "Non-Goal: external base URI / #anchor refs unsupported",
		"ref.json|remote ref, containing refs itself":                                "Non-Goal: external HTTP $ref unsupported",
		"ref.json|naive replacement of $ref with its destination is not correct":     "D7: non-local $ref inside enum literal rejected by full-tree $ref scan",
	}
	skipCases := map[string]string{
		// MySQL 8.0.45 classifies DOUBLE 1.0 as number (not integer) — core #30779 requirement!
		"type.json|integer type matches integers|a float with zero fractional part is an integer":               "MySQL 8.0.45 #30779: DOUBLE 1.0 is not integer",
		"type.json|multiple types can be specified in an array|a float with zero fractional part is an integer": "MySQL 8.0.45 #30779: DOUBLE 1.0 is not integer",
	}

	entries, err := os.ReadDir(filepath.Join("testdata", "draft4"))
	require.NoError(t, err)

	ctx := context.Background()
	totalPassed := 0
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		if _, skip := skipFiles[entry.Name()]; skip {
			continue
		}
		raw, err := os.ReadFile(filepath.Join("testdata", "draft4", entry.Name()))
		require.NoError(t, err)
		var groups []draft4Group
		require.NoError(t, json.Unmarshal(raw, &groups), entry.Name())

		for _, g := range groups {
			gKey := entry.Name() + "|" + g.Description
			if _, skip := skipGroups[gKey]; skip {
				continue
			}
			sv := parseTestJSON(t, string(g.Schema))
			compiled, err := Compile(ctx, "json_schema_valid", sv, testTier2Compiler{})
			require.NoError(t, err, "compile failed for %s: %s", gKey, string(g.Schema))

			for _, tc := range g.Tests {
				cKey := gKey + "|" + tc.Description
				if _, skip := skipCases[cKey]; skip {
					continue
				}
				dv := parseTestJSON(t, string(tc.Data))
				res, err := compiled.Validate(ctx, dv, true, nil)
				require.NoError(t, err, cKey)
				require.Equal(t, tc.Valid, res.Valid, "FAILED %s\nschema=%s\ndata=%s\nerr=%+v", cKey, string(g.Schema), string(tc.Data), res.Err)
				totalPassed++
			}
		}
	}
	t.Logf("Official Draft 4 Suite passed %d cases", totalPassed)
	require.GreaterOrEqual(t, totalPassed, 200)
}

func TestLargeStringDocumentDoesNotTripAuxBudget(t *testing.T) {
	// Zero-copy string inspection (minLength/maxLength) must not charge
	// auxBytesUsed, so validating an array whose total string bytes exceed
	// 16 MiB succeeds without spurious auxiliary-memory errors.
	sv := parseTestJSON(t, `{"type":"array","items":{"type":"string","minLength":1}}`)
	compiled, err := Compile(context.Background(), "json_schema_valid", sv, DefaultRegexCompiler{})
	require.NoError(t, err)

	bigStr := &ownedValue{kind: KindString, str: []byte(strings.Repeat("a", 1<<20)), size: 1 << 20}
	elems := make([]*ownedValue, 20) // 20 MiB > maxAuxMemoryBytes (16 MiB)
	for i := range elems {
		elems[i] = bigStr
	}
	doc := &ownedValue{kind: KindArray, elems: elems, size: 20 << 20}
	res, err := compiled.Validate(context.Background(), doc, false, nil)
	require.NoError(t, err)
	require.True(t, res.Valid)
}

func TestRegexBackrefLiteralBoundary(t *testing.T) {
	defer regexp2.StopTimeoutClock()
	ctx := context.Background()
	for _, suffix := range []string{`\x32`, `\u0032`} {
		tr := TranslateMySQLRegex(`^(a)\1` + suffix + "$")
		require.Equal(t, RegexStatusValidTier2, tr.Status)
		m, _, err := testTier2Compiler{}.CompileRegex(tr.Translated, RegexTier2)
		require.NoError(t, err)
		for _, tc := range []struct {
			subject string
			want    bool
		}{{"aa2", true}, {"a\n", false}} {
			got, err := m.Match(ctx, nil, []byte(tc.subject))
			require.NoError(t, err)
			require.Equal(t, tc.want, got, tr.Translated)
		}
	}
}

func TestRegexExpansionBudget(t *testing.T) {
	_, _, compileErr := DefaultRegexCompiler{}.CompileRegex("private{1001}", RegexTier1)
	require.ErrorContains(t, compileErr, "cannot be compiled")
	require.NotContains(t, compileErr.Error(), "1001")

	pat := `{"pattern":"(?:` + strings.Repeat("a", 64) + `){1000}"}`
	ctx := context.Background()
	one, err := Compile(ctx, "json_schema_valid", parseTestJSON(t, pat), nil)
	require.NoError(t, err)
	require.Greater(t, one.EstimatedBytes(), 4<<20)
	group := `{"allOf":[` + strings.Repeat(pat+",", 15) + pat + "]}"
	_, err = Compile(ctx, "json_schema_valid", parseTestJSON(t, group), nil)
	require.ErrorContains(t, err, errCompileBudgetExceeded.Error())
}

func TestSchemaIndexPathBudget(t *testing.T) {
	ctx := context.Background()
	// A long, percent-encoded parent is shared by all array elements.
	key := strings.Repeat(" ", 1024)
	root := parseTestJSON(t, `{"`+key+`":[`+strings.Repeat("{},", 4095)+`{}]}`)
	_, err := indexSchemaValue(ctx, root)
	require.ErrorIs(t, err, errCompileBudgetExceeded)

	// Scalar leaves do not require index entries, but refs must still resolve.
	root = parseTestJSON(t, `{"`+key+`":[`+strings.Repeat("0,", 4095)+`0],"$ref":"#/`+key+`/4095"}`)
	_, err = Compile(ctx, "json_schema_valid", root, nil)
	require.NoError(t, err)
}

func TestUniqueItemsAuxBudget(t *testing.T) {
	ctx := context.Background()
	obj, err := Compile(ctx, "json_schema_valid", parseTestJSON(t, `{"uniqueItems":true}`), nil)
	require.NoError(t, err)
	doc := parseTestJSON(t, `[1,2,3,1]`)
	for _, limit := range []int64{63, 64} {
		wb := &workBudget{visitsLeft: 100, equalityLeft: 100, auxBytesCap: limit}
		violation, err := validateArray(ctx, obj.root, doc, nil, true, wb, nil)
		if limit == 63 {
			require.ErrorIs(t, err, errAuxMemoryBudgetExceeded)
		} else {
			require.NoError(t, err)
			require.Equal(t, "uniqueItems", violation.Keyword)
			require.Equal(t, "#/3", violation.DocumentLocation)
		}
	}
}

type scratchString struct {
	*goValue
	reads int
}

func (v *scratchString) StringScratchBytes() int { return 8 }

func (v *scratchString) StringBytes() ([]byte, error) {
	v.reads++
	return v.str, nil
}

func TestStringScratchChargedBeforeEquality(t *testing.T) {
	v := &scratchString{goValue: parseTestJSON(t, `"x"`)}
	wb := &workBudget{auxBytesCap: 15, equalityLeft: 100}
	_, err := valuesEqual(context.Background(), v, v, 1, wb)
	require.ErrorIs(t, err, errAuxMemoryBudgetExceeded)
	require.Equal(t, 1, v.reads)
}

func TestContainerDepthWithScalarLeaf(t *testing.T) {
	ctx := context.Background()
	for _, wrap := range [][2]string{{"[", "]"}, {`{"a":`, "}"}} {
		for _, depth := range []int{99, 100, 101} {
			raw := strings.Repeat(wrap[0], depth) + "1" + strings.Repeat(wrap[1], depth)
			doc := parseTestJSON(t, raw)
			clone, cloneErr := cloneToOwned(ctx, doc, 1, newCompileBudget())
			_, hashErr := hashValue(ctx, doc, 1, nil)
			eq, eqErr := valuesEqual(ctx, doc, doc, 1, nil)
			if depth > MaxNestingDepth {
				for _, err := range []error{cloneErr, hashErr, eqErr} {
					require.ErrorIs(t, err, errDepthExceeded)
				}
				continue
			}
			require.NoError(t, cloneErr)
			require.NoError(t, hashErr)
			require.NoError(t, eqErr)
			require.True(t, eq)
			eq, err := valuesEqual(ctx, doc, clone, 1, nil)
			require.NoError(t, err)
			require.True(t, eq)
		}
	}
}

type cancelOnLookup struct {
	Value
	cancel  context.CancelFunc
	lookups int
}

func (v *cancelOnLookup) ObjectLookup(key []byte) (Value, bool, error) {
	v.lookups++
	v.cancel()
	return v.Value.ObjectLookup(key)
}

func TestFinalLookupCancellation(t *testing.T) {
	keys, fields := make([]string, 256), make([]string, 256)
	for i := range keys {
		keys[i] = `"k` + strconv.Itoa(i) + `"`
		fields[i] = keys[i] + ":1"
	}
	doc := parseTestJSON(t, "{"+strings.Join(fields, ",")+"}")
	list := "[" + strings.Join(keys, ",") + "]"
	for _, raw := range []string{
		`{"required":["k0"]}`, `{"required":["missing"]}`,
		`{"required":` + list + "}", `{"dependencies":{"k0":` + list + "}}",
	} {
		s, err := Compile(context.Background(), "json_schema_valid", parseTestJSON(t, raw), nil)
		require.NoError(t, err)
		for _, report := range []bool{false, true} {
			ctx, cancel := context.WithCancel(context.Background())
			v := &cancelOnLookup{Value: doc, cancel: cancel}
			_, err := s.Validate(ctx, v, report, nil)
			cancel()
			require.ErrorIs(t, err, context.Canceled)
			require.LessOrEqual(t, v.lookups, 64)
		}
	}
}

func TestOverlappingPropertyReports(t *testing.T) {
	const raw = `{"properties":{"a":{"maximum":3,"type":"number"},"b":{"type":"number"}},"patternProperties":{"^a":{"minimum":2,"type":"integer"}}}`
	ctx := context.Background()
	s, err := Compile(ctx, "json_schema_validation_report", parseTestJSON(t, raw), nil)
	require.NoError(t, err)
	for _, tc := range []struct{ doc, kw, schemaLoc, docLoc string }{
		{`{"a":2}`, "", "", ""},
		{`{"a":1}`, "patternProperties", "#", "#/a"},
		{`{"a":4}`, "patternProperties", "#", "#/a"},
		{`{"a":false}`, "patternProperties", "#", "#/a"},
		{`{"b":false}`, "type", "#/properties/b", "#/b"},
	} {
		res, err := s.Validate(ctx, parseTestJSON(t, tc.doc), true, nil)
		require.NoError(t, err)
		require.Equal(t, tc.kw == "", res.Valid)
		if !res.Valid {
			require.Equal(t, &ValidationError{Keyword: tc.kw, SchemaLocation: tc.schemaLoc, DocumentLocation: tc.docLoc}, res.Err)
		}
	}
}

// Intercept only the keyword read during compilation, after schema indexing.
type cancelRequiredArray struct {
	Value
	cancel context.CancelFunc
	reads  int
}

func (v *cancelRequiredArray) ObjectLookup(key []byte) (Value, bool, error) {
	if bytes.Equal(key, kwRequired) {
		return &requiredArrayView{v}, true, nil
	}
	return v.Value.ObjectLookup(key)
}

type requiredArrayView struct{ *cancelRequiredArray }

func (v *requiredArrayView) Kind() Kind    { return KindArray }
func (v *requiredArrayView) ArrayLen() int { return 256 }

func (v *cancelRequiredArray) ArrayElem(i int) (Value, error) {
	v.reads++
	v.cancel()
	return &goValue{kind: KindString, str: []byte(strconv.Itoa(i))}, nil
}

func TestCancelDuringRequiredCompilation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	root := &cancelRequiredArray{Value: parseTestJSON(t, `{}`), cancel: cancel}
	_, err := Compile(ctx, "json_schema_valid", root, nil)
	require.ErrorIs(t, err, context.Canceled)
	require.Positive(t, root.reads)
	require.LessOrEqual(t, root.reads, 64)
}
