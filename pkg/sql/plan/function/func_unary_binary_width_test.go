// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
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
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestBinaryRegistrationUsesRestorableSourceBoundedTypes(t *testing.T) {
	tests := []struct {
		name      string
		source    types.Type
		wantOID   types.T
		wantWidth int32
		wantDDL   string
	}{
		{name: "VARCHAR uses its UTF8 byte bound", source: types.New(types.T_varchar, 600, 0), wantOID: types.T_varbinary, wantWidth: 2400, wantDDL: "VARBINARY(2400)"},
		{name: "VARBINARY keeps its byte bound", source: types.New(types.T_varbinary, 255, 0), wantOID: types.T_varbinary, wantWidth: 255, wantDDL: "VARBINARY(255)"},
		{name: "fixed BINARY becomes bounded variable binary", source: types.New(types.T_binary, 4, 0), wantOID: types.T_varbinary, wantWidth: 4, wantDDL: "VARBINARY(4)"},
		{name: "BLOB uses its declared byte bound", source: types.New(types.T_blob, types.MaxStringSize, 0), wantOID: types.T_varbinary, wantWidth: 65535, wantDDL: "VARBINARY(65535)"},
		{name: "unbounded TEXT has no artificial cap", source: types.T_text.ToType(), wantOID: types.T_blob, wantWidth: 0, wantDDL: "LONGBLOB"},
		{name: "wide BLOB has no artificial cap", source: types.New(types.T_blob, types.MaxMediumTextLen, 0), wantOID: types.T_blob, wantWidth: 0, wantDDL: "LONGBLOB"},
		{name: "untyped NULL has a restorable type", source: types.T_any.ToType(), wantOID: types.T_blob, wantWidth: 0, wantDDL: "LONGBLOB"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			fn, err := GetFunctionByName(context.Background(), "binary", []types.Type{test.source})
			require.NoError(t, err)
			require.Equal(t, EncodeOverloadID(BINARY, 1), fn.GetEncodedOverloadID())
			if test.source.Oid.IsMySQLString() {
				_, needCast := fn.ShouldDoImplicitTypeCast()
				require.False(t, needCast, "string inputs must not coerce through VARCHAR")
			}
			got := fn.GetReturnType()
			require.Equal(t, test.wantOID, got.Oid)
			require.Equal(t, test.wantWidth, got.Width)
			require.Equal(t, types.CharsetBinary, got.Charset)
			ddl, ok := types.FormatSQLColumnType(got)
			require.True(t, ok)
			require.Equal(t, test.wantDDL, ddl)
		})
	}
}

func TestBinaryPreservesUnsizedBytes(t *testing.T) {
	embeddedZero := bytes.Repeat([]byte{'a'}, 255)
	embeddedZero = append(embeddedZero, 0, 'b', 'c')
	tests := []struct {
		name  string
		value []byte
		null  bool
	}{
		{name: "empty", value: []byte{}},
		{name: "one byte", value: []byte("x")},
		{name: "254 bytes", value: bytes.Repeat([]byte{'x'}, 254)},
		{name: "255 bytes", value: bytes.Repeat([]byte{'x'}, 255)},
		{name: "256 bytes", value: append(bytes.Repeat([]byte{'x'}, 255), 'a')},
		{name: "300 bytes", value: bytes.Repeat([]byte("abc"), 100)},
		{name: "512 bytes", value: bytes.Repeat([]byte{'z'}, 512)},
		{name: "65535 bytes", value: bytes.Repeat([]byte{'w'}, 65535)},
		{name: "65536 bytes", value: bytes.Repeat([]byte{'w'}, 65536)},
		{name: "UTF8 258 bytes", value: bytes.Repeat([]byte("中"), 86)},
		{name: "embedded zero", value: embeddedZero},
		{name: "NULL", null: true},
	}

	proc := testutil.NewProcess(t)
	defer proc.Free()
	for _, constant := range []bool{false, true} {
		for _, test := range tests {
			name := fmt.Sprintf("rows/%s", test.name)
			input := NewFunctionTestInput(types.T_varchar.ToType(), []string{string(test.value)}, []bool{test.null})
			if constant {
				name = fmt.Sprintf("constant/%s", test.name)
				input = NewFunctionTestConstInput(types.T_varchar.ToType(), []string{string(test.value)}, []bool{test.null})
			}
			t.Run(name, func(t *testing.T) {
				tc := NewFunctionTestCase(proc,
					[]FunctionTestInput{input},
					NewFunctionTestResult(types.T_blob.ToType(), false, []string{string(test.value)}, []bool{test.null}),
					Binary)
				ok, info := tc.RunAndFree()
				require.True(t, ok, info)
			})
		}
	}
}

func TestBinaryLegacyOverloadRetainsReleaseBehavior(t *testing.T) {
	ov, err := GetFunctionById(context.Background(), EncodeOverloadID(BINARY, 0))
	require.NoError(t, err)
	require.Equal(t, 0, ov.overloadId)

	t.Run("release result type", func(t *testing.T) {
		got := ov.retType([]types.Type{types.T_varchar.ToType()})
		require.Equal(t, types.T_binary, got.Oid)
	})

	t.Run("release 255 byte boundary", func(t *testing.T) {
		values := []string{
			string(bytes.Repeat([]byte{'x'}, 256)),
			string(bytes.Repeat([]byte("abc"), 100)),
			string(bytes.Repeat([]byte{'z'}, 512)),
			"",
		}
		nulls := []bool{false, false, false, true}
		want := []string{
			string(bytes.Repeat([]byte{'x'}, 255)),
			string(bytes.Repeat([]byte("abc"), 100)[:255]),
			string(bytes.Repeat([]byte{'z'}, 255)),
			"",
		}
		proc := testutil.NewProcess(t)
		defer proc.Free()
		tc := NewFunctionTestCase(proc,
			[]FunctionTestInput{NewFunctionTestInput(types.T_varchar.ToType(), values, nulls)},
			NewFunctionTestResult(types.T_binary.ToType(), false, want, nulls),
			executeLogicOfOverload(ov.newOp()))
		ok, info := tc.RunAndFree()
		require.True(t, ok, info)
	})
}
