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
	"context"
	"encoding/binary"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function/internal/jsonschema"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function/internal/regexp2"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

type jsonSchemaOverloadCase struct {
	name      string
	schema    string
	doc       string
	valid     bool
	reportErr string // optional exact report for an invalid document
}

func TestJsonSchemaIssue36458LargeIntegerMatrix(t *testing.T) {
	checkJsonSchemaOverloads(t, []jsonSchemaOverloadCase{
		{
			name:      "enum int64 max vs max-1",
			schema:    `{"enum":[9223372036854775807]}`,
			doc:       `9223372036854775806`,
			valid:     false,
			reportErr: `{"document-location":"#","reason":"The JSON document location '#' failed requirement 'enum' at JSON Schema location '#'","schema-failed-keyword":"enum","schema-location":"#","valid":false}`,
		},
		{
			name:   "enum int64 exact match",
			schema: `{"enum":[9223372036854775807]}`,
			doc:    `9223372036854775807`,
			valid:  true,
		},
		{
			name:      "enum uint64 max vs max-1",
			schema:    `{"enum":[18446744073709551615]}`,
			doc:       `18446744073709551614`,
			valid:     false,
			reportErr: `{"document-location":"#","reason":"The JSON document location '#' failed requirement 'enum' at JSON Schema location '#'","schema-failed-keyword":"enum","schema-location":"#","valid":false}`,
		},
		{
			name:   "enum uint64 exact match",
			schema: `{"enum":[18446744073709551615]}`,
			doc:    `18446744073709551615`,
			valid:  true,
		},
		{
			name:      "enum int64 min vs min+1",
			schema:    `{"enum":[-9223372036854775808]}`,
			doc:       `-9223372036854775807`,
			valid:     false,
			reportErr: `{"document-location":"#","reason":"The JSON document location '#' failed requirement 'enum' at JSON Schema location '#'","schema-failed-keyword":"enum","schema-location":"#","valid":false}`,
		},
		{
			name:   "enum 2^53+1 vs 2^53+2 distinct",
			schema: `{"enum":[9007199254740993]}`,
			doc:    `9007199254740994`,
			valid:  false,
		},
		{
			name:   "enum 2^55 int matches 2^55 double",
			schema: `{"enum":[36028797018963968.0]}`,
			doc:    `36028797018963968`,
			valid:  true,
		},
		{
			name:   "enum 2^60 int matches 2^60 double",
			schema: `{"enum":[1152921504606846976.0]}`,
			doc:    `1152921504606846976`,
			valid:  true,
		},
		{
			name:   "enum negative zero double does not equal int 0",
			schema: `{"enum":[0]}`,
			doc:    `-0.0`,
			valid:  false,
		},
		{
			name:   "enum negative zero int equals int 0",
			schema: `{"enum":[0]}`,
			doc:    `-0`,
			valid:  true,
		},
		{
			name:   "uniqueItems distinct int64 near max",
			schema: `{"type":"array","uniqueItems":true}`,
			doc:    `[9223372036854775807, 9223372036854775806]`,
			valid:  true,
		},
		{
			name:      "uniqueItems duplicate int64 max",
			schema:    `{"type":"array","uniqueItems":true}`,
			doc:       `[9223372036854775807, 9223372036854775807]`,
			valid:     false,
			reportErr: `{"document-location":"#/1","reason":"The JSON document location '#/1' failed requirement 'uniqueItems' at JSON Schema location '#'","schema-failed-keyword":"uniqueItems","schema-location":"#","valid":false}`,
		},
		{
			name:   "uniqueItems distinct uint64 near max",
			schema: `{"type":"array","uniqueItems":true}`,
			doc:    `[18446744073709551615, 18446744073709551614]`,
			valid:  true,
		},
		{
			name:   "uniqueItems duplicate 2^55 int and double",
			schema: `{"type":"array","uniqueItems":true}`,
			doc:    `[36028797018963968, 36028797018963968.0]`,
			valid:  false,
		},
		{
			name:   "uniqueItems distinct int 0 and double -0.0",
			schema: `{"type":"array","uniqueItems":true}`,
			doc:    `[0, -0.0]`,
			valid:  true,
		},
		{
			name:   "not enum distinct large int",
			schema: `{"not":{"enum":[9223372036854775807]}}`,
			doc:    `9223372036854775806`,
			valid:  true,
		},
		{
			name:   "oneOf enum distinct large ints",
			schema: `{"oneOf":[{"enum":[9223372036854775807]},{"enum":[9223372036854775806]}]}`,
			doc:    `9223372036854775806`,
			valid:  true,
		},
		{
			name:   "local ref enum distinct large int",
			schema: `{"properties":{"id":{"$ref":"#/definitions/id"}},"definitions":{"id":{"enum":[9223372036854775807]}}}`,
			doc:    `{"id":9223372036854775806}`,
			valid:  false,
		},
	})
}

func TestJsonSchemaRegexOverloads(t *testing.T) {
	defer regexp2.StopTimeoutClock()
	before := jsonSchemaRegexp2ActiveBytes.Load()
	const patternErr = `{"document-location":"#","reason":"The JSON document location '#' failed requirement 'pattern' at JSON Schema location '#'","schema-failed-keyword":"pattern","schema-location":"#","valid":false}`
	const propertyErr = `{"document-location":"#/b","reason":"The JSON document location '#/b' failed requirement 'patternProperties' at JSON Schema location '#'","schema-failed-keyword":"patternProperties","schema-location":"#","valid":false}`
	checkJsonSchemaOverloads(t, []jsonSchemaOverloadCase{
		{"absent", `{"pattern":"^(a)?b\\1$"}`, `"b"`, false, patternErr},
		{"alternate", `{"pattern":"^(?:(a)|b)\\1$"}`, `"b"`, false, patternErr},
		{"empty", `{"pattern":"^(a*)b\\1$"}`, `"b"`, true, ""},
		{"present", `{"pattern":"^(a)?b\\1$"}`, `"aba"`, true, ""},
		{"property absent", `{"patternProperties":{"^(a)?b\\1$":{"type":"integer"}}}`, `{"b":"x"}`, true, ""},
		{"property empty", `{"patternProperties":{"^(a*)b\\1$":{"type":"integer"}}}`, `{"b":"x"}`, false, propertyErr},
		{"stacked", `{"pattern":"^a{0032}{0032}$"}`, `"b"`, false, patternErr},
		{"nested", `{"pattern":"^(?:a{32}){32}$"}`, `"` + strings.Repeat("a", 1024) + `"`, true, ""},
		{"property nested", `{"patternProperties":{"^(?:b{32}){32}$":{"type":"integer"}}}`, `{"b":"x"}`, true, ""},
		{"property stacked", `{"patternProperties":{"^b{32}{32}$":{"type":"integer"}},"additionalProperties":false}`, `{"` + strings.Repeat("b", 1024) + `":1}`, true, ""},
	})
	require.Equal(t, before, jsonSchemaRegexp2ActiveBytes.Load())
}

func checkJsonSchemaOverloads(t *testing.T, cases []jsonSchemaOverloadCase) {
	t.Helper()
	proc := testutil.NewProcess(t)

	overloads := [][2]types.Type{
		{types.T_varchar.ToType(), types.T_varchar.ToType()},
		{types.T_json.ToType(), types.T_json.ToType()},
		{types.T_varchar.ToType(), types.T_json.ToType()},
		{types.T_json.ToType(), types.T_varchar.ToType()},
	}

	for _, tc := range cases {
		for _, ov := range overloads {
			sVal, dVal := tc.schema, tc.doc
			if ov[0].Oid == types.T_json {
				sVal = mustJsonBinaryString(t, tc.schema)
			}
			if ov[1].Oid == types.T_json {
				dVal = mustJsonBinaryString(t, tc.doc)
			}
			t.Run(fmt.Sprintf("%s/%s_%s", tc.name, ov[0].Oid, ov[1].Oid), func(t *testing.T) {
				checkFunction(t, proc, JsonSchemaValid,
					NewFunctionTestResult(types.T_bool.ToType(), false, []bool{tc.valid}, nil),
					NewFunctionTestInput(ov[0], []string{sVal}, nil),
					NewFunctionTestInput(ov[1], []string{dVal}, nil),
				)
				if tc.valid || tc.reportErr != "" {
					wantRep := `{"valid":true}`
					if !tc.valid {
						wantRep = tc.reportErr
					}
					checkFunction(t, proc, JsonSchemaValidationReport,
						NewFunctionTestResult(types.T_json.ToType(), false, []string{mustJsonBinaryString(t, wantRep)}, nil),
						NewFunctionTestInput(ov[0], []string{sVal}, nil),
						NewFunctionTestInput(ov[1], []string{dVal}, nil),
					)
				}
			})
		}
	}
}

func TestJsonSchemaConsolidatedIssues30779To30789(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer regexp2.StopTimeoutClock()

	t.Run("issue30779 integer token and multipleOf", func(t *testing.T) {
		cases := []struct {
			schema string
			doc    string
			valid  bool
		}{
			{`{"type":"integer"}`, `1.0`, false},
			{`{"type":"integer"}`, `1e20`, false},
			{`{"type":"integer"}`, `1`, true},
			{`{"type":"number","multipleOf":0.1}`, `0.3`, true},
			{`{"type":"number","multipleOf":0.01}`, `1.23`, true},
			{`{"type":"number","multipleOf":3}`, `9`, true},
			{`{"type":"number","multipleOf":3}`, `10`, false},
		}
		for _, tc := range cases {
			checkFunction(t, proc, JsonSchemaValid,
				NewFunctionTestResult(types.T_bool.ToType(), false, []bool{tc.valid}, nil),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{tc.schema}, nil),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{tc.doc}, nil),
			)
		}
	})

	t.Run("issue30779 TpCodeDecimal classification", func(t *testing.T) {
		decInt := newTypedByteJson(bytejson.TpCodeDecimal, "1")
		decIntRaw, err := decInt.Marshal()
		require.NoError(t, err)
		decFrac := newTypedByteJson(bytejson.TpCodeDecimal, "1.0")
		decFracRaw, err := decFrac.Marshal()
		require.NoError(t, err)

		checkFunction(t, proc, JsonSchemaValid,
			NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true, false}, nil),
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{`{"type":"integer"}`, `{"type":"integer"}`}, nil),
			NewFunctionTestInput(types.T_json.ToType(), []string{string(decIntRaw), string(decFracRaw)}, nil),
		)
	})

	t.Run("issue30780 malformed keyword values ignored", func(t *testing.T) {
		cases := []struct {
			schema string
			doc    string
			valid  bool
		}{
			{`{"type":"string","minLength":"abc"}`, `"x"`, true},
			{`{"type":"string","maxLength":-5}`, `"x"`, true},
			{`{"type":"string","pattern":123}`, `"x"`, true},
			{`{"type":"string","pattern":"["}`, `"x"`, true},
			{`{"type":"object","required":"a"}`, `{}`, true},
			{`{"type":"object","properties":123}`, `{}`, true},
			{`{"type":"array","items":123}`, `[1,2]`, true},
			{`{"type":"array","uniqueItems":"yes"}`, `[1,1]`, true},
			{`{"not":123}`, `"anything"`, false},
		}
		for _, tc := range cases {
			checkFunction(t, proc, JsonSchemaValid,
				NewFunctionTestResult(types.T_bool.ToType(), false, []bool{tc.valid}, nil),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{tc.schema}, nil),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{tc.doc}, nil),
			)
		}
	})

	t.Run("issue30787 lookahead and backref Tier-2 regex", func(t *testing.T) {
		beforeBytes := jsonSchemaRegexp2ActiveBytes.Load()
		cases := []struct {
			schema string
			doc    string
			valid  bool
		}{
			{`{"type":"string","pattern":"^(?=.*[A-Z])(?=.*[0-9]).{6,}$"}`, `"Abc123"`, true},
			{`{"type":"string","pattern":"^(?=.*[A-Z])(?=.*[0-9]).{6,}$"}`, `"abcdef"`, false},
			{`{"type":"string","pattern":"^(?!foo).*$"}`, `"bar"`, true},
			{`{"type":"string","pattern":"^(?!foo).*$"}`, `"foobar"`, false},
			{`{"type":"string","pattern":"^([a-z]+)-\\1$"}`, `"ab-ab"`, true},
			{`{"type":"string","pattern":"^([a-z]+)-\\1$"}`, `"ab-cd"`, false},
			{`{"type":"object","patternProperties":{"^(?=a).*":{"type":"integer"}}}`, `{"abc":1,"def":"str"}`, true},
			{`{"type":"object","patternProperties":{"^(?=a).*":{"type":"integer"}}}`, `{"abc":"bad"}`, false},
		}
		for _, tc := range cases {
			checkFunction(t, proc, JsonSchemaValid,
				NewFunctionTestResult(types.T_bool.ToType(), false, []bool{tc.valid}, nil),
				NewFunctionTestConstInput(types.T_varchar.ToType(), []string{tc.schema}, nil),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{tc.doc}, nil),
			)
		}
		// Batch cleanup must refund all Tier-2 memory charges back to baseline.
		require.Equal(t, beforeBytes, jsonSchemaRegexp2ActiveBytes.Load())
	})

	t.Run("issue30787 Tier-2 per-row eval cap and error scrubbing", func(t *testing.T) {
		beforeBytes := jsonSchemaRegexp2ActiveBytes.Load()
		// 70 object keys against a Tier-2 patternProperties triggers the 64 eval/row cap.
		var sb strings.Builder
		sb.WriteByte('{')
		for i := 0; i < jsonSchemaRegexp2MaxRowEvals+6; i++ {
			if i > 0 {
				sb.WriteByte(',')
			}
			fmt.Fprintf(&sb, `"k%03d":1`, i)
		}
		sb.WriteByte('}')

		tc := NewFunctionTestCase(proc,
			[]FunctionTestInput{
				NewFunctionTestConstInput(types.T_varchar.ToType(), []string{`{"type":"object","patternProperties":{"^(?=k).*":{"type":"integer"}}}`}, nil),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{sb.String()}, nil),
			},
			NewFunctionTestResult(types.T_bool.ToType(), false, nil, nil),
			JsonSchemaValid,
		)
		defer tc.Free()
		require.NoError(t, tc.result.PreExtendAndReset(tc.fnLength))
		err := tc.fn(tc.parameters, tc.result, tc.proc, tc.fnLength)
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidArg), err)
		require.NotContains(t, err.Error(), "k000")
		require.NotContains(t, err.Error(), "(?=k)")
		require.Equal(t, beforeBytes, jsonSchemaRegexp2ActiveBytes.Load())
	})

	t.Run("issue30787 Tier-2 batch cache eviction refunds global budget", func(t *testing.T) {
		beforeBytes := jsonSchemaRegexp2ActiveBytes.Load()
		evalCtx := newJsonSchemaRegexEvalCtx()
		defer func() {
			evalCtx.Close()
			require.Equal(t, beforeBytes, jsonSchemaRegexp2ActiveBytes.Load())
		}()
		// Force eviction across distinct patterns under the 8 MiB batch cap.
		for i := 0; i < 6; i++ {
			pat := fmt.Sprintf(`^(?=a%d)[a-z0-9]+$`, i)
			tr := jsonschema.TranslateMySQLRegex(pat)
			require.Equal(t, jsonschema.RegexStatusValidTier2, tr.Status)
			matcher, _, err := jsonSchemaRegexCompiler{}.CompileRegex(tr.Translated, jsonschema.RegexTier2)
			require.NoError(t, err)
			m := matcher.(*jsonSchemaTier2Matcher)
			_, err = evalCtx.acquireMatcher(m, 100, 2<<20)
			require.NoError(t, err)
			require.LessOrEqual(t, evalCtx.liveBytes, jsonSchemaRegexp2BatchCacheCap)
		}
		require.Less(t, len(evalCtx.entries), 6)
		evalCtx.Close()
		require.Equal(t, beforeBytes, jsonSchemaRegexp2ActiveBytes.Load())
	})
}

func TestJsonSchemaConstCacheLifecycleAndAntiUAF(t *testing.T) {
	proc := testutil.NewProcess(t)
	op := newOpBuiltInJsonSchema(true)
	defer func() {
		require.NoError(t, op.free())
		require.Zero(t, op.retainedBytes())
	}()

	schemaBytes := []byte(mustJsonBinaryString(t, `{"type":"object","properties":{"v":{"enum":["alpha",9223372036854775807]}}}`))
	schemaBuf := append([]byte(nil), schemaBytes...)

	runBatch := func(schemaRaw []byte, docRaw string) bool {
		tc := NewFunctionTestCase(proc,
			[]FunctionTestInput{
				NewFunctionTestConstInput(types.T_json.ToType(), []string{string(schemaRaw)}, nil),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{docRaw}, nil),
			},
			NewFunctionTestResult(types.T_bool.ToType(), false, nil, nil),
			op.eval,
		)
		defer tc.Free()
		require.NoError(t, tc.result.PreExtendAndReset(tc.fnLength))
		require.NoError(t, op.eval(tc.parameters, tc.result, proc, tc.fnLength))
		vec := tc.result.GetResultVector()
		return vector.MustFixedColWithTypeCheck[bool](vec)[0]
	}

	require.True(t, runBatch(schemaBuf, `{"v":"alpha"}`))
	require.Equal(t, uint64(1), op.compiles)
	require.Equal(t, uint64(0), op.compileHits)
	require.Greater(t, op.retainedBytes(), uint64(0))
	require.LessOrEqual(t, op.retainedBytes(), uint64(jsonSchemaCacheMaxTotalBytes))

	// Warm hit with identical constant schema bytes.
	require.True(t, runBatch(schemaBuf, `{"v":9223372036854775807}`))
	require.Equal(t, uint64(1), op.compiles)
	require.Equal(t, uint64(1), op.compileHits)
	require.False(t, runBatch(schemaBuf, `{"v":9223372036854775806}`))
	require.Equal(t, uint64(1), op.compiles)
	require.Equal(t, uint64(2), op.compileHits)

	// Anti-UAF: corrupt caller buffer in place; cached compiled schema remains intact.
	for i := range schemaBuf {
		schemaBuf[i] = 0xff
	}
	require.True(t, runBatch(schemaBytes, `{"v":"alpha"}`))
	require.Equal(t, uint64(3), op.compileHits)

	// Different schema replaces the 1-entry cache cleanly.
	otherSchema := []byte(mustJsonBinaryString(t, `{"type":"integer"}`))
	require.True(t, runBatch(otherSchema, `42`))
	require.Equal(t, uint64(2), op.compiles)

	// Reset drops all retained memory and forces recompile next call.
	require.NoError(t, op.reset())
	require.Zero(t, op.retainedBytes())
	require.True(t, runBatch(otherSchema, `42`))
	require.Equal(t, uint64(3), op.compiles)
}

func TestJsonSchemaConstCacheOversizedNotRetained(t *testing.T) {
	proc := testutil.NewProcess(t)
	op := newOpBuiltInJsonSchema(true)
	defer func() { _ = op.free() }()

	// Build a valid schema slightly over the 1 MiB cache admission cap.
	pad := strings.Repeat("a", jsonSchemaCacheMaxRawBytes+128)
	bigSchema := fmt.Sprintf(`{"type":"integer","description":"%s"}`, pad)

	tc := NewFunctionTestCase(proc,
		[]FunctionTestInput{
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{bigSchema}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{`1`}, nil),
		},
		NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true}, nil),
		op.eval,
	)
	defer tc.Free()
	s, info := tc.Run()
	require.True(t, s, info)
	require.False(t, op.hasCached)
	require.Zero(t, op.retainedBytes())

	// Small source, large expanded RE2 program. It can be evaluated but
	// must not survive in the constant-schema cache.
	pattern := `{"pattern":"(?:` + strings.Repeat("a", 64) + `){1000}"}`
	compiled, err := op.compileOrReuseConst(proc.Ctx, []byte(pattern), true)
	require.NoError(t, err)
	require.Greater(t, compiled.EstimatedBytes(), jsonSchemaCacheMaxTotalBytes)
	require.False(t, op.hasCached)
	require.Zero(t, op.retainedBytes())
}

func TestJsonSchemaMalformedStoredBinaryRejected(t *testing.T) {
	proc := testutil.NewProcess(t)

	// Construct malformed binary JSON payloads directly:
	// 1. Empty slice
	// 2. Truncated object
	// 3. Invalid UTF-8 string
	// 4. Unsorted object keys ("b" before "a")
	unsortedObj := buildRawBinaryObjectForTest([]string{"b", "a"})
	badUTF8Str := []byte{byte(bytejson.TpCodeString), 2, 0xff, 0xfe}
	malformed := []struct {
		name string
		raw  []byte
	}{
		{"empty", []byte{}},
		{"truncated_object", []byte{byte(bytejson.TpCodeObject), 1, 0, 0}},
		{"invalid_utf8_string", badUTF8Str},
		{"unsorted_keys", unsortedObj},
	}

	for _, tc := range malformed {
		t.Run("doc_"+tc.name, func(t *testing.T) {
			fTC := NewFunctionTestCase(proc,
				[]FunctionTestInput{
					NewFunctionTestConstInput(types.T_varchar.ToType(), []string{`{"type":"object"}`}, nil),
					NewFunctionTestInput(types.T_json.ToType(), []string{string(tc.raw)}, nil),
				},
				NewFunctionTestResult(types.T_bool.ToType(), false, nil, nil),
				JsonSchemaValid,
			)
			defer fTC.Free()
			require.NoError(t, fTC.result.PreExtendAndReset(fTC.fnLength))
			err := fTC.fn(fTC.parameters, fTC.result, fTC.proc, fTC.fnLength)
			require.Error(t, err)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidArg), err)
		})
		t.Run("schema_"+tc.name, func(t *testing.T) {
			fTC := NewFunctionTestCase(proc,
				[]FunctionTestInput{
					NewFunctionTestInput(types.T_json.ToType(), []string{string(tc.raw)}, nil),
					NewFunctionTestInput(types.T_varchar.ToType(), []string{`{}`}, nil),
				},
				NewFunctionTestResult(types.T_bool.ToType(), false, nil, nil),
				JsonSchemaValid,
			)
			defer fTC.Free()
			require.NoError(t, fTC.result.PreExtendAndReset(fTC.fnLength))
			err := fTC.fn(fTC.parameters, fTC.result, fTC.proc, fTC.fnLength)
			require.Error(t, err)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidArg), err)
		})
	}
}

func buildRawBinaryObjectForTest(keys []string) []byte {
	// Binary object format: [TpCodeObject][cnt uint32][size uint32][key entries (off u32, len u16)*n][val entries (tp u8, val/off u32)*n][keys...]
	n := len(keys)
	headerSize := 8 + n*6 + n*5
	buf := make([]byte, 1+headerSize)
	buf[0] = byte(bytejson.TpCodeObject)
	binary.LittleEndian.PutUint32(buf[1:5], uint32(n))
	keyOff := headerSize
	for i, k := range keys {
		entry := 1 + 8 + i*6
		binary.LittleEndian.PutUint32(buf[entry:entry+4], uint32(keyOff))
		binary.LittleEndian.PutUint16(buf[entry+4:entry+6], uint16(len(k)))
		buf = append(buf, k...)
		keyOff += len(k)
	}
	for i := 0; i < n; i++ {
		entry := 1 + 8 + n*6 + i*5
		buf[entry] = byte(bytejson.TpCodeLiteral)
		buf[entry+1] = bytejson.LiteralNull
	}
	binary.LittleEndian.PutUint32(buf[5:9], uint32(len(buf)-1))
	return buf
}

func TestJsonSchemaProducerCompatibility(t *testing.T) {
	proc := testutil.NewProcess(t)

	// Feed outputs produced by JSON_OBJECT, JSON_ARRAY, JSON_SET, JSON_MERGE_PATCH,
	// JSON_MERGE_PRESERVE, and typed scalars (Date/Time/Datetime/Decimal/Blob/Opaque/Bit)
	// into JSON_SCHEMA_VALID to verify ValidateStoredJSONDocument accepts every MO producer.
	objVec := runJsonFunctionForTest(t, proc, []FunctionTestInput{
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"k"}, nil),
		NewFunctionTestInput(types.T_int64.ToType(), []int64{42}, nil),
	}, types.T_json.ToType(), newOpBuiltInJsonObject().jsonObject)

	setVec := runJsonFunctionForTest(t, proc, []FunctionTestInput{
		NewFunctionTestInput(types.T_varchar.ToType(), []string{`{"a":1}`}, nil),
		NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"$.b"}, nil),
		NewFunctionTestConstInput(types.T_int64.ToType(), []int64{2}, nil),
	}, types.T_json.ToType(), newOpBuiltInJsonSet().buildJsonSet)

	patchVec := runJsonFunctionForTest(t, proc, []FunctionTestInput{
		NewFunctionTestInput(types.T_varchar.ToType(), []string{`{"a":1,"b":2}`}, nil),
		NewFunctionTestInput(types.T_varchar.ToType(), []string{`{"b":null,"c":3}`}, nil),
	}, types.T_json.ToType(), newOpBuiltInJsonMerge().buildJsonMergePatch)

	preserveVec := runJsonFunctionForTest(t, proc, []FunctionTestInput{
		NewFunctionTestInput(types.T_varchar.ToType(), []string{`{"a":[1]}`}, nil),
		NewFunctionTestInput(types.T_varchar.ToType(), []string{`{"a":[2]}`}, nil),
	}, types.T_json.ToType(), newOpBuiltInJsonMerge().buildJsonMergePreserve)

	for _, tc := range []struct {
		name   string
		vec    *vector.Vector
		schema string
	}{
		{"json_object", objVec, `{"type":"object","properties":{"k":{"type":"integer"}},"required":["k"]}`},
		{"json_set", setVec, `{"type":"object","properties":{"a":{"type":"integer"},"b":{"type":"integer"}},"required":["a","b"]}`},
		{"json_merge_patch", patchVec, `{"type":"object","properties":{"a":{"type":"integer"},"c":{"type":"integer"}},"additionalProperties":false}`},
		{"json_merge_preserve", preserveVec, `{"type":"object","properties":{"a":{"type":"array","minItems":2,"uniqueItems":true}}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := tc.vec.GetRawBytesAt(0)
			checkFunction(t, proc, JsonSchemaValid,
				NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true}, nil),
				NewFunctionTestConstInput(types.T_varchar.ToType(), []string{tc.schema}, nil),
				NewFunctionTestInput(types.T_json.ToType(), []string{string(raw)}, nil),
			)
		})
	}

	// Verify typed scalars (date, time, datetime, blob, opaque, bit) validate as strings.
	for _, sc := range []struct {
		name string
		tp   bytejson.TpCode
		val  string
	}{
		{"date", bytejson.TpCodeDate, "2024-01-02"},
		{"time", bytejson.TpCodeTime, "03:04:05"},
		{"datetime", bytejson.TpCodeDatetime, "2024-01-02 03:04:05"},
		{"blob", bytejson.TpCodeBlob, "AQ=="},
		{"opaque", bytejson.TpCodeOpaque, "raw"},
		{"bit", bytejson.TpCodeBit, "\x01"},
	} {
		t.Run("scalar_"+sc.name, func(t *testing.T) {
			bj := newTypedByteJson(sc.tp, sc.val)
			raw, err := bj.Marshal()
			require.NoError(t, err)
			checkFunction(t, proc, JsonSchemaValid,
				NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true}, nil),
				NewFunctionTestConstInput(types.T_varchar.ToType(), []string{`{"type":"string","minLength":1}`}, nil),
				NewFunctionTestInput(types.T_json.ToType(), []string{string(raw)}, nil),
			)
		})
	}
}

func mustJsonBinaryStringTB(tb testing.TB, s string) string {
	tb.Helper()
	bj, err := types.ParseStringToByteJson(s)
	require.NoError(tb, err)
	data, err := bj.Marshal()
	require.NoError(tb, err)
	return string(data)
}

func BenchmarkJsonSchemaConst10KRows(b *testing.B) {
	proc := testutil.NewProcess(b)
	const rows = 10000
	docs := make([]string, rows)
	for i := 0; i < rows; i++ {
		docs[i] = mustJsonBinaryStringTB(b, fmt.Sprintf(`{"id":%d,"name":"user_%d","score":%d}`, 9223372036854770000+i, i, i%100))
	}
	schema := `{"type":"object","properties":{"id":{"type":"integer"},"name":{"type":"string","pattern":"^user_[0-9]+$"},"score":{"type":"number","minimum":0,"maximum":100}},"required":["id","name"]}`

	op := newOpBuiltInJsonSchema(true)
	defer func() { _ = op.free() }()

	tc := NewFunctionTestCase(proc,
		[]FunctionTestInput{
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{schema}, nil),
			NewFunctionTestInput(types.T_json.ToType(), docs, nil),
		},
		NewFunctionTestResult(types.T_bool.ToType(), false, nil, nil),
		op.eval,
	)
	defer tc.Free()
	tc.parameters[0].SetLength(rows)
	tc.fnLength = rows

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := tc.result.PreExtendAndReset(tc.fnLength); err != nil {
			b.Fatal(err)
		}
		if err := op.eval(tc.parameters, tc.result, proc, tc.fnLength); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	if tc.result.GetResultVector().Length() != rows {
		b.Fatalf("expected %d output rows, got %d", rows, tc.result.GetResultVector().Length())
	}
	if op.compiles != 1 {
		b.Fatalf("expected exactly 1 const schema compile, got %d", op.compiles)
	}
}

func BenchmarkJsonSchemaLargeEnum(b *testing.B) {
	proc := testutil.NewProcess(b)
	var sb strings.Builder
	sb.WriteString(`{"enum":[`)
	for i := 0; i < 1000; i++ {
		if i > 0 {
			sb.WriteByte(',')
		}
		fmt.Fprintf(&sb, `%d`, int64(9223372036854770000)+int64(i))
	}
	sb.WriteString(`]}`)

	docs := make([]string, 1000)
	for i := range docs {
		docs[i] = fmt.Sprintf(`%d`, int64(9223372036854770000)+int64(i))
	}
	op := newOpBuiltInJsonSchema(true)
	defer func() { _ = op.free() }()
	tc := NewFunctionTestCase(proc,
		[]FunctionTestInput{
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{sb.String()}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), docs, nil),
		},
		NewFunctionTestResult(types.T_bool.ToType(), false, nil, nil),
		op.eval,
	)
	defer tc.Free()
	tc.parameters[0].SetLength(len(docs))
	tc.fnLength = len(docs)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := tc.result.PreExtendAndReset(tc.fnLength); err != nil {
			b.Fatal(err)
		}
		if err := op.eval(tc.parameters, tc.result, proc, tc.fnLength); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	if tc.result.GetResultVector().Length() != len(docs) {
		b.Fatalf("expected %d output rows, got %d", len(docs), tc.result.GetResultVector().Length())
	}
}

func BenchmarkJsonSchemaLargeUniqueItems(b *testing.B) {
	proc := testutil.NewProcess(b)
	var sb strings.Builder
	sb.WriteByte('[')
	for i := 0; i < 500; i++ {
		if i > 0 {
			sb.WriteByte(',')
		}
		fmt.Fprintf(&sb, `%d`, int64(9223372036854770000)+int64(i))
	}
	sb.WriteByte(']')
	doc := mustJsonBinaryStringTB(b, sb.String())

	op := newOpBuiltInJsonSchema(true)
	defer func() { _ = op.free() }()
	tc := NewFunctionTestCase(proc,
		[]FunctionTestInput{
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{`{"type":"array","uniqueItems":true}`}, nil),
			NewFunctionTestInput(types.T_json.ToType(), []string{doc}, nil),
		},
		NewFunctionTestResult(types.T_bool.ToType(), false, nil, nil),
		op.eval,
	)
	defer tc.Free()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := tc.result.PreExtendAndReset(tc.fnLength); err != nil {
			b.Fatal(err)
		}
		if err := op.eval(tc.parameters, tc.result, proc, tc.fnLength); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkJsonSchemaPatternPropertiesTier1AndTier2(b *testing.B) {
	proc := testutil.NewProcess(b)
	defer regexp2.StopTimeoutClock()
	doc := mustJsonBinaryStringTB(b, `{"a_1":1,"a_2":2,"b_1":"ok","b_2":"ok"}`)
	for _, tc := range []struct {
		name   string
		schema string
	}{
		{"tier1", `{"type":"object","patternProperties":{"^a_[0-9]+$":{"type":"integer"},"^b_[0-9]+$":{"type":"string"}}}`},
		{"tier2_lookahead", `{"type":"object","patternProperties":{"^(?=a_)[a-z0-9_]+$":{"type":"integer"},"^(?=b_)[a-z0-9_]+$":{"type":"string"}}}`},
	} {
		b.Run(tc.name, func(b *testing.B) {
			op := newOpBuiltInJsonSchema(true)
			defer func() { _ = op.free() }()
			fTC := NewFunctionTestCase(proc,
				[]FunctionTestInput{
					NewFunctionTestConstInput(types.T_varchar.ToType(), []string{tc.schema}, nil),
					NewFunctionTestInput(types.T_json.ToType(), []string{doc}, nil),
				},
				NewFunctionTestResult(types.T_bool.ToType(), false, nil, nil),
				op.eval,
			)
			defer fTC.Free()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := fTC.result.PreExtendAndReset(fTC.fnLength); err != nil {
					b.Fatal(err)
				}
				if err := op.eval(fTC.parameters, fTC.result, proc, fTC.fnLength); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestJsonSchemaWideCacheBudget(t *testing.T) {
	proc := testutil.NewProcess(t)
	op := newOpBuiltInJsonSchema(true)
	defer func() { _ = op.free() }()
	wide := func(n int) []byte {
		return []byte(`{"allOf":[` + strings.Repeat("{},", n-1) + "{}]}")
	}
	compiled, err := op.compileOrReuseConst(proc.Ctx, wide(14000), true)
	require.NoError(t, err)
	require.Greater(t, compiled.EstimatedBytes(), jsonSchemaCacheMaxTotalBytes)
	require.Zero(t, op.retainedBytes())
	_, err = op.compileOrReuseConst(proc.Ctx, wide(32000), true)
	require.ErrorContains(t, err, "compiled size exceeds budget")
	require.Zero(t, op.retainedBytes())
}

func TestJsonSchemaSpecialScalarScratch(t *testing.T) {
	proc := testutil.NewProcess(t)
	v, err := makeByteJsonValue(newTypedByteJson(bytejson.TpCodeOpaque, strings.Repeat("a", 13<<20)))
	require.NoError(t, err)
	for _, schema := range []string{`{"minLength":1}`, `{"enum":["ok"]}`, `{"type":"string"}`} {
		bj, err := types.ParseStringToByteJson(schema)
		require.NoError(t, err)
		c, err := compileByteJsonDraft4Schema(proc.Ctx, "json_schema_valid", bj)
		require.NoError(t, err)
		result, err := c.Validate(proc.Ctx, v, true, nil)
		if schema == `{"type":"string"}` {
			require.NoError(t, err)
			require.True(t, result.Valid)
		} else {
			require.ErrorContains(t, err, "auxiliary memory exceeds budget")
		}
	}
}

func TestJsonSchemaValidationBoundaries(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer regexp2.StopTimeoutClock()
	check := func(t *testing.T, schema, doc, keyword, schemaLoc, docLoc string) {
		t.Helper()
		report := `{"valid":true}`
		if keyword != "" {
			report = fmt.Sprintf(`{"document-location":"%[1]s","reason":"The JSON document location '%[1]s' failed requirement '%[2]s' at JSON Schema location '%[3]s'","schema-failed-keyword":"%[2]s","schema-location":"%[3]s","valid":false}`, docLoc, keyword, schemaLoc)
		}
		for _, oid := range []types.T{types.T_varchar, types.T_json} {
			d := doc
			if oid == types.T_json {
				d = mustJsonBinaryString(t, doc)
			}
			sIn := NewFunctionTestConstInput(types.T_varchar.ToType(), []string{schema}, nil)
			dIn := NewFunctionTestInput(oid.ToType(), []string{d}, nil)
			checkFunction(t, proc, JsonSchemaValid, NewFunctionTestResult(types.T_bool.ToType(), false, []bool{keyword == ""}, nil), sIn, dIn)
			checkFunction(t, proc, JsonSchemaValidationReport, NewFunctionTestResult(types.T_json.ToType(), false, []string{mustJsonBinaryString(t, report)}, nil), sIn, dIn)
		}
	}
	t.Run("escape", func(t *testing.T) {
		check(t, `{"pattern":"^\\p{2}$"}`, `"x"`, "pattern", "#", "#")
		check(t, `{"pattern":"^\\p{2}$"}`, `"pp"`, "", "", "")
		check(t, `{"pattern":"^\\p{L}$"}`, `"x"`, "", "", "")
		for _, prefix := range []string{"", "(?=.)"} {
			pat := "^" + prefix + `\\01$`
			s := `{"pattern":"` + pat + `"}`
			check(t, s, `"x"`, "pattern", "#", "#")
			check(t, s, `"\u00001"`, "", "", "")
			check(t, s, `"\u0001"`, "pattern", "#", "#")
			check(t, `{"pattern":"^`+prefix+`[\\01]$"}`, `"1"`, "", "", "")
			check(t, `{"pattern":"^`+prefix+`[\\01]$"}`, `"2"`, "pattern", "#", "#")
			props := `{"patternProperties":{"` + pat + `":{"type":"number"}}}`
			check(t, props, `{"\u00001":false}`, "patternProperties", "#", "#/%001")
			check(t, props, `{"x":false}`, "", "", "")
		}
	})
	t.Run("POSIX classes", func(t *testing.T) {
		for _, prefix := range []string{"", "(?=.)"} {
			for _, tc := range []struct{ name, match, miss string }{
				{"d", "1", "x"}, {"DIGIT", "1", "x"}, {"w", "_", "!"}, {"S", " ", "x"}, {"AlPhA", "a", "1"},
			} {
				pat := "^" + prefix + "[[:" + tc.name + ":]]$"
				schema := `{"pattern":"` + pat + `"}`
				check(t, schema, `"`+tc.miss+`"`, "pattern", "#", "#")
				check(t, schema, `"`+tc.match+`"`, "", "", "")
				props := `{"patternProperties":{"` + pat + `":{"type":"number"}}}`
				loc := strings.ReplaceAll(tc.match, " ", "%20")
				check(t, props, `{"`+tc.match+`":false}`, "patternProperties", "#", "#/"+loc)
				check(t, props, `{"`+tc.miss+`":false}`, "", "", "")
			}
			check(t, `{"pattern":"^`+prefix+`[[:unknown:]]$"}`, `"x"`, "", "", "")
			check(t, `{"patternProperties":{"^`+prefix+`[[:unknown:]]$":{"type":"number"}}}`, `{"x":false}`, "", "", "")
		}
	})
	t.Run("depth", func(t *testing.T) {
		for _, wrap := range [][2]string{{"[", "]"}, {`{"a":`, "}"}} {
			for _, depth := range []int{99, 100, 101} {
				doc := strings.Repeat(wrap[0], depth) + "1" + strings.Repeat(wrap[1], depth)
				if depth == 101 {
					for _, isStr := range []bool{true, false} {
						raw := doc
						if !isStr {
							raw = mustJsonBinaryString(t, doc)
						}
						_, err := selectJsonDocDecoder(isStr)(proc.Ctx, []byte(raw), "json_schema_valid")
						require.ErrorContains(t, err, jsonschema.ErrReasonDepth)
					}
					continue
				}
				check(t, `{"enum":[0]}`, doc, "enum", "#", "#")
				check(t, `{"not":{"enum":[0]}}`, doc, "", "", "")
				if depth == 99 {
					check(t, `{"uniqueItems":true}`, "["+doc+","+doc+"]", "uniqueItems", "#", "#/1")
				}
			}
		}
	})
	t.Run("fragment", func(t *testing.T) {
		check(t, `{"properties":{"a:b":{"type":"string"}}}`, `{"a:b":1}`, "type", "#/properties/a%3Ab", "#/a%3Ab")
		check(t, `{"properties":{"!$&'()*+,;=:@?-._~/":{"type":"string"}}}`, `{"!$&'()*+,;=:@?-._~/":1}`, "type", "#/properties/%21%24%26%27%28%29%2A%2B%2C%3B%3D%3A%40%3F-._~0~1", "#/%21%24%26%27%28%29%2A%2B%2C%3B%3D%3A%40%3F-._~0~1")
	})
	t.Run("overlap", func(t *testing.T) {
		check(t, `{"properties":{"a":{"type":"string"}},"patternProperties":{"^a":{"type":"number"}}}`, `{"a":1}`, "patternProperties", "#", "#/a")
	})
}

func TestJsonSchemaRegexp2CompileIsolation(t *testing.T) {
	defer regexp2.StopTimeoutClock()
	var prefix strings.Builder
	for i := 1; i <= 50; i++ {
		prefix.WriteRune(rune(i << 8))
	}
	pattern := prefix.String() + "(?=x)"
	icu, schema := regexp2ActiveSubjectBytes.Load(), jsonSchemaRegexp2ActiveBytes.Load()
	root, err := newOpBuiltInRegexp().regMap.getRegexp2MatcherWithMatchType(pattern, "", false)
	require.NoError(t, err)
	require.Equal(t, icu, regexp2ActiveSubjectBytes.Load())

	// Leave 96 KiB available. The 50 prefix pages alone need 100 KiB.
	t.Run("pressure", func(t *testing.T) {
		held, err := acquireRegexp2BudgetFrom(&regexp2ActiveSubjectBytes, regexp2MaxActiveSubjectBytes, regexp2MaxActiveSubjectBytes-icu-(96<<10))
		require.NoError(t, err)
		defer regexp2ActiveSubjectBytes.Add(-held)

		_, err = newOpBuiltInRegexp().regMap.getRegexp2MatcherWithMatchType(pattern, "", false)
		require.ErrorContains(t, err, "active memory budget")
		prepared, err := root.forSubject("x")
		defer prepared.release()
		require.ErrorContains(t, err, "active memory budget")
		_, _, err = jsonSchemaRegexCompiler{}.CompileRegex(pattern, jsonschema.RegexTier2)
		require.NoError(t, err)
		require.Equal(t, icu+held, regexp2ActiveSubjectBytes.Load())
		require.Equal(t, schema, jsonSchemaRegexp2ActiveBytes.Load())
	})

	_, _, _, err = regexp2PrepareExpression("(")
	require.Error(t, err)
	require.Equal(t, icu, regexp2ActiveSubjectBytes.Load())
	prepared, err := root.forSubject(prefix.String() + "x")
	require.NoError(t, err)
	defer prepared.release()
	require.Equal(t, icu+128<<10+8*int64(len(root.expression)), regexp2ActiveSubjectBytes.Load())
	require.Equal(t, schema, jsonSchemaRegexp2ActiveBytes.Load())
	prepared.release()
	require.Equal(t, icu, regexp2ActiveSubjectBytes.Load())
}

func TestJsonSchemaTier2PrefixBudget(t *testing.T) {
	defer regexp2.StopTimeoutClock()
	before := jsonSchemaRegexp2ActiveBytes.Load()
	var prefix strings.Builder
	for i := 1; i <= 50; i++ {
		prefix.WriteRune(rune(i << 8))
	}
	pat := prefix.String() + "(?=x)"
	matcher, retained, err := jsonSchemaRegexCompiler{}.CompileRegex(pat, jsonschema.RegexTier2)
	require.NoError(t, err)
	// Each distinct high byte needs its own 256-int Boyer-Moore page.
	const pages = 50 * 256 * 8
	require.Greater(t, 42*pages, jsonSchemaCacheMaxTotalBytes)
	require.Greater(t, 165*pages, jsonschema.MaxSchemaBytes)
	ctx := context.Background()
	op := newOpBuiltInJsonSchema(true)
	defer func() { require.NoError(t, op.free()) }()
	for _, n := range []int{42, 165} {
		item := `{"pattern":"` + pat + `"}`
		schema := `{"allOf":[` + strings.Repeat(item+",", n-1) + item + "]}"
		_, err := op.compileOrReuseConst(ctx, []byte(schema), true)
		require.NoError(t, err)
		require.True(t, op.hasCached)
		require.LessOrEqual(t, op.retainedBytes(), uint64(jsonSchemaCacheMaxTotalBytes))
		require.Equal(t, before, jsonSchemaRegexp2ActiveBytes.Load())
	}
	// Count the actual struct, text and backing arrays independently of
	// the estimator, rejecting any pointer to an executable program.
	v := reflect.ValueOf(matcher).Elem()
	actual := int(v.Type().Size())
	var countDynamic func(reflect.Value)
	countDynamic = func(v reflect.Value) {
		switch v.Kind() {
		case reflect.Struct:
			for i := 0; i < v.NumField(); i++ {
				countDynamic(v.Field(i))
			}
		case reflect.Slice:
			actual += v.Cap() * int(v.Type().Elem().Size())
			for i := 0; i < v.Len(); i++ {
				countDynamic(v.Index(i))
			}
		case reflect.String:
			actual += v.Len()
		case reflect.Int, reflect.Int64, reflect.Bool:
		default:
			t.Fatalf("unexpected retained Tier-2 storage %s", v.Type())
		}
	}
	countDynamic(v)
	require.GreaterOrEqual(t, retained, actual)
	batch := newJsonSchemaRegexEvalCtx()
	defer batch.Close()
	// Leave enough headroom for the old source-only allowance, but not
	// enough for the prefix pages and the other match-time allocations.
	reserved, err := acquireRegexp2BudgetFrom(&jsonSchemaRegexp2ActiveBytes, jsonSchemaRegexp2CNMaxBytes, jsonSchemaRegexp2CNMaxBytes-before-(150<<10))
	require.NoError(t, err)
	_, err = matcher.Match(ctx, batch, []byte(prefix.String()+"x"))
	jsonSchemaRegexp2ActiveBytes.Add(-reserved)
	require.Error(t, err)
	require.Zero(t, batch.liveBytes)
	require.Empty(t, batch.entries)
	require.Equal(t, before, jsonSchemaRegexp2ActiveBytes.Load())
	ok, err := matcher.Match(ctx, batch, []byte(prefix.String()+"x"))
	require.NoError(t, err)
	require.True(t, ok)
	require.GreaterOrEqual(t, batch.liveBytes, int64(pages+64<<10))
	require.Equal(t, before+batch.liveBytes, jsonSchemaRegexp2ActiveBytes.Load())
	batch.Close()
	require.Equal(t, before, jsonSchemaRegexp2ActiveBytes.Load())
}

type cancelAtRegexDeadline struct {
	context.Context
	cancel context.CancelFunc
}

func (c cancelAtRegexDeadline) Deadline() (time.Time, bool) {
	c.cancel()
	return time.Time{}, false
}

func TestJsonSchemaFinalRowCancellation(t *testing.T) {
	defer regexp2.StopTimeoutClock()
	for _, boolean := range []bool{true, false} {
		proc := testutil.NewProcess(t)
		op := newOpBuiltInJsonSchema(boolean)
		resultType := types.T_bool
		if !boolean {
			resultType = types.T_json
		}
		tc := NewFunctionTestCase(proc, []FunctionTestInput{
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{`{"pattern":"^(?=x)x$"}`}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{`"x"`}, nil),
		}, NewFunctionTestResult(resultType.ToType(), false, nil, nil), op.eval)
		defer tc.Free()
		before := jsonSchemaRegexp2ActiveBytes.Load()
		original := proc.Ctx
		ctx, cancel := context.WithCancel(original)
		require.NoError(t, tc.result.PreExtendAndReset(tc.fnLength))
		proc.Ctx = cancelAtRegexDeadline{ctx, cancel}
		err := op.eval(tc.parameters, tc.result, proc, tc.fnLength)
		proc.Ctx = original
		cancel()
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, before, jsonSchemaRegexp2ActiveBytes.Load())
		require.NoError(t, tc.result.PreExtendAndReset(tc.fnLength))
		require.NoError(t, op.eval(tc.parameters, tc.result, proc, tc.fnLength))
		require.Equal(t, before, jsonSchemaRegexp2ActiveBytes.Load())
		require.NoError(t, op.free())
	}
}

func TestJsonSchemaPreLoopDispatchMatrix(t *testing.T) {
	proc := testutil.NewProcess(t)
	schemaText := `{"type":"integer","minimum":10}`
	schemaBin := mustJsonBinaryString(t, schemaText)
	badSchema := `true`

	encodeVal := func(typ types.Type, s string) string {
		if typ.Oid == types.T_json {
			return mustJsonBinaryString(t, s)
		}
		return s
	}

	failReport := mustJsonBinaryString(t, `{"document-location":"#","reason":"The JSON document location '#' failed requirement 'minimum' at JSON Schema location '#'","schema-failed-keyword":"minimum","schema-location":"#","valid":false}`)
	okReport := mustJsonBinaryString(t, `{"valid":true}`)

	for _, pair := range [][2]types.Type{
		{types.T_varchar.ToType(), types.T_varchar.ToType()},
		{types.T_json.ToType(), types.T_json.ToType()},
		{types.T_varchar.ToType(), types.T_json.ToType()},
		{types.T_json.ToType(), types.T_varchar.ToType()},
	} {
		sVal := schemaText
		if pair[0].Oid == types.T_json {
			sVal = schemaBin
		}
		dOk := encodeVal(pair[1], `12`)
		dFail := encodeVal(pair[1], `5`)

		t.Run(fmt.Sprintf("%s_%s", pair[0].Oid, pair[1].Oid), func(t *testing.T) {
			// 1. Constant schema + null-free docs (both valid & report)
			checkFunction(t, proc, JsonSchemaValid,
				NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true, false}, nil),
				NewFunctionTestConstInput(pair[0], []string{sVal, sVal}, nil),
				NewFunctionTestInput(pair[1], []string{dOk, dFail}, nil),
			)
			checkFunction(t, proc, JsonSchemaValidationReport,
				NewFunctionTestResult(types.T_json.ToType(), false, []string{okReport, failReport}, nil),
				NewFunctionTestConstInput(pair[0], []string{sVal, sVal}, nil),
				NewFunctionTestInput(pair[1], []string{dOk, dFail}, nil),
			)

			// 2. Constant schema + nullable docs (both valid & report)
			checkFunction(t, proc, JsonSchemaValid,
				NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true, false, false}, []bool{false, true, false}),
				NewFunctionTestConstInput(pair[0], []string{sVal, sVal, sVal}, nil),
				NewFunctionTestInput(pair[1], []string{dOk, "", dFail}, []bool{false, true, false}),
			)
			checkFunction(t, proc, JsonSchemaValidationReport,
				NewFunctionTestResult(types.T_json.ToType(), false, []string{okReport, "", failReport}, []bool{false, true, false}),
				NewFunctionTestConstInput(pair[0], []string{sVal, sVal, sVal}, nil),
				NewFunctionTestInput(pair[1], []string{dOk, "", dFail}, []bool{false, true, false}),
			)

			// 3. Constant invalid schema + const-NULL doc short-circuit (both valid & report)
			badS := encodeVal(pair[0], badSchema)
			checkFunction(t, proc, JsonSchemaValid,
				NewFunctionTestResult(types.T_bool.ToType(), false, []bool{false, false}, []bool{true, true}),
				NewFunctionTestConstInput(pair[0], []string{badS, badS}, nil),
				NewFunctionTestConstInput(pair[1], []string{"", ""}, []bool{true, true}),
			)
			checkFunction(t, proc, JsonSchemaValidationReport,
				NewFunctionTestResult(types.T_json.ToType(), false, []string{"", ""}, []bool{true, true}),
				NewFunctionTestConstInput(pair[0], []string{badS, badS}, nil),
				NewFunctionTestConstInput(pair[1], []string{"", ""}, []bool{true, true}),
			)

			// 4. Dynamic schema + null-free docs (both valid & report)
			checkFunction(t, proc, JsonSchemaValid,
				NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true, false}, nil),
				NewFunctionTestInput(pair[0], []string{sVal, sVal}, nil),
				NewFunctionTestInput(pair[1], []string{dOk, dFail}, nil),
			)
			checkFunction(t, proc, JsonSchemaValidationReport,
				NewFunctionTestResult(types.T_json.ToType(), false, []string{okReport, failReport}, nil),
				NewFunctionTestInput(pair[0], []string{sVal, sVal}, nil),
				NewFunctionTestInput(pair[1], []string{dOk, dFail}, nil),
			)

			// 5. Dynamic schema + nullable schema/doc (both valid & report)
			checkFunction(t, proc, JsonSchemaValid,
				NewFunctionTestResult(types.T_bool.ToType(), false, []bool{false, false, true}, []bool{true, true, false}),
				NewFunctionTestInput(pair[0], []string{"", sVal, sVal}, []bool{true, false, false}),
				NewFunctionTestInput(pair[1], []string{dOk, "", dOk}, []bool{false, true, false}),
			)
			checkFunction(t, proc, JsonSchemaValidationReport,
				NewFunctionTestResult(types.T_json.ToType(), false, []string{"", "", okReport}, []bool{true, true, false}),
				NewFunctionTestInput(pair[0], []string{"", sVal, sVal}, []bool{true, false, false}),
				NewFunctionTestInput(pair[1], []string{dOk, "", dOk}, []bool{false, true, false}),
			)

			// 6. Dynamic invalid schema + const-NULL doc returns all NULL without failing
			checkFunction(t, proc, JsonSchemaValid,
				NewFunctionTestResult(types.T_bool.ToType(), false, []bool{false, false}, []bool{true, true}),
				NewFunctionTestInput(pair[0], []string{badS, badS}, nil),
				NewFunctionTestConstInput(pair[1], []string{"", ""}, []bool{true, true}),
			)
			checkFunction(t, proc, JsonSchemaValidationReport,
				NewFunctionTestResult(types.T_json.ToType(), false, []string{"", ""}, []bool{true, true}),
				NewFunctionTestInput(pair[0], []string{badS, badS}, nil),
				NewFunctionTestConstInput(pair[1], []string{"", ""}, []bool{true, true}),
			)
		})
	}
}
