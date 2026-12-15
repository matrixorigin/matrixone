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

package plan

import (
	"encoding/hex"
	"testing"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func requireTableDumpJSONTypeOverloads(t *testing.T, def *planpb.TableDef, overload int32) {
	t.Helper()
	var actual []int32
	for _, item := range tableDumpExpressions(def) {
		require.NoError(t, planpb.VisitExprTree(item.expr, func(expr *planpb.Expr) error {
			ref := expr.GetF().GetFunc()
			if ref == nil || ref.ObjName != "json_type" {
				return nil
			}
			fid, oid := function.DecodeOverloadID(ref.Obj)
			require.Equal(t, int32(function.JSON_TYPE), fid)
			actual = append(actual, oid)
			return nil
		}))
	}
	require.Equal(t, []int32{overload, overload}, actual)
}

func TestTableDumpJSONTypeBindingCompatibility(t *testing.T) {
	compiler := NewMockCompilerContext(false, newPlanTestProcess(t))
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, `create table t (
		id int primary key,
		doc json,
		kind varchar(32) generated always as (json_type(doc)) stored,
		constraint valid_kind check (json_type(doc) in ('INTEGER', 'UNSIGNED INTEGER'))
	)`, 1)
	require.NoError(t, err)
	defer stmt.Free()
	built, err := BuildPlan(compiler, stmt, false, nil)
	require.NoError(t, err)
	fresh := built.GetDdl().GetCreateTable().GetTableDef()
	requireTableDumpJSONTypeOverloads(t, fresh, 1)

	legacy := proto.Clone(fresh).(*planpb.TableDef)
	for _, item := range tableDumpExpressions(legacy) {
		require.NoError(t, planpb.VisitExprTree(item.expr, func(expr *planpb.Expr) error {
			// The actual v4.2.9 wire fixture below has these zero-value metadata fields.
			expr.Typ.Charset = 0
			if lit := expr.GetLit(); lit != nil && lit.LiteralForm == planpb.StringLiteralForm_STRING_LITERAL_TEXT {
				lit.LiteralForm = planpb.StringLiteralForm_STRING_LITERAL_NONE
			}
			if ref := expr.GetF().GetFunc(); ref != nil && ref.ObjName == "json_type" {
				ref.Obj = function.EncodeOverloadID(function.JSON_TYPE, 0)
			}
			return nil
		}))
	}
	requireTableDumpJSONTypeOverloads(t, legacy, 0)

	for _, tc := range []struct {
		name     string
		target   *planpb.TableDef
		supplied *planpb.TableDef
	}{
		{name: "fresh archive", target: fresh, supplied: fresh},
		{name: "released archive", target: legacy, supplied: legacy},
		{name: "released archive into fresh target", target: fresh, supplied: legacy},
	} {
		t.Run(tc.name, func(t *testing.T) {
			beforeTarget := proto.Clone(tc.target)
			beforeSupplied := proto.Clone(tc.supplied)
			for range 2 {
				sensitive, err := AnalyzeTableDumpBindings(compiler, tc.target, tc.supplied)
				require.NoError(t, err)
				require.True(t, sensitive)
			}
			require.True(t, proto.Equal(beforeTarget, tc.target))
			require.True(t, proto.Equal(beforeSupplied, tc.supplied))
		})
	}

	sensitive, err := AnalyzeTableDumpBindings(compiler, fresh, nil)
	require.NoError(t, err)
	require.True(t, sensitive)
	_, _, err = RecoverTableDumpV1Bindings(compiler, fresh)
	require.ErrorContains(t, err, "legacy table dump cannot verify persisted expression bindings")
	_, _, err = RecoverTableDumpV1BindingsForEra(compiler, fresh, TableDumpV1RandomBytesReleased)
	require.ErrorContains(t, err, "legacy table dump cannot verify persisted expression bindings")

	recovered, releasedPower, err := RecoverTableDumpV1BindingsForVerifiedRelease(compiler, fresh)
	require.NoError(t, err)
	require.False(t, releasedPower)
	require.NotNil(t, recovered)
	requireTableDumpJSONTypeOverloads(t, recovered, 0)
	encoded, err := proto.Marshal(recovered)
	require.NoError(t, err)
	var restored planpb.TableDef
	require.NoError(t, proto.Unmarshal(encoded, &restored))
	requireTableDumpJSONTypeOverloads(t, &restored, 0)
	_, err = AnalyzeTableDumpBindings(compiler, &restored, &restored)
	require.NoError(t, err)
	_, err = AnalyzeTableDumpBindings(compiler, fresh, &restored)
	require.NoError(t, err)

	forged := proto.Clone(&restored).(*planpb.TableDef)
	changed := false
	require.NoError(t, planpb.VisitExprTree(tableDumpExpressions(forged)[0].expr, func(expr *planpb.Expr) error {
		if ref := expr.GetF().GetFunc(); ref != nil && ref.ObjName == "json_type" {
			expr.Typ.Width++
			changed = true
		}
		return nil
	}))
	require.True(t, changed)
	_, err = AnalyzeTableDumpBindings(compiler, fresh, forged)
	require.ErrorContains(t, err, "table dump cannot verify bound generated expression kind")
}

func TestTableDumpVerifiesV429JSONTypeBindings(t *testing.T) {
	generatedBytes, err := hex.DecodeString("0A520A04083D20203A4A0A142080808080D043420B636173745F73747269637412280A06083D20FFFF033A1E0A122080808080803942096A736F6E5F7479706512080A02083E2A02100112080A04083D20205A00120E4A534F4E5F5459504528646F63291801")
	require.NoError(t, err)
	extraBytes, err := hex.DecodeString("0803508040588002920186010A1A72656C65617365645F6A736F6E5F747970655F696E7465676572124A0A02080A3A440A0342013D12280A06083D20FFFF033A1E0A122080808080803942096A736F6E5F7479706512080A02083E2A02100112130A06083D1001200712095A07494E54454745521A1C4A534F4E5F545950452860646F636029203D2027494E544547455227")
	require.NoError(t, err)
	var generated planpb.GeneratedCol
	require.NoError(t, generated.Unmarshal(generatedBytes))
	var extra api.SchemaExtra
	require.NoError(t, extra.Unmarshal(extraBytes))
	require.Len(t, extra.Checks, 1)

	compiler := NewMockCompilerContext(false, newPlanTestProcess(t))
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, "create table released_json_type ("+
		"id int primary key, doc json, kind varchar(32) generated always as (JSON_TYPE(doc)) stored, "+
		"constraint released_json_type_integer check (JSON_TYPE(`doc`) = 'INTEGER'))", 1)
	require.NoError(t, err)
	defer stmt.Free()
	built, err := BuildPlan(compiler, stmt, false, nil)
	require.NoError(t, err)
	target := built.GetDdl().GetCreateTable().GetTableDef()
	stored := proto.Clone(target).(*planpb.TableDef)
	stored.Checks = extra.Checks
	stored.Cols[2].GeneratedCol = &generated
	requireTableDumpJSONTypeOverloads(t, stored, 0)

	before := proto.Clone(stored)
	for _, pair := range []struct {
		name             string
		target, supplied *planpb.TableDef
	}{
		{name: "old catalog dump", target: stored, supplied: stored},
		{name: "old payload into fresh target", target: target, supplied: stored},
	} {
		t.Run(pair.name, func(t *testing.T) {
			sensitive, err := AnalyzeTableDumpBindings(compiler, pair.target, pair.supplied)
			require.NoError(t, err)
			require.True(t, sensitive)
		})
	}
	require.True(t, proto.Equal(before, stored))

	_, _, err = RecoverTableDumpV1Bindings(compiler, target)
	require.ErrorContains(t, err, "legacy table dump cannot verify persisted expression bindings")
	recovered, releasedPower, err := RecoverTableDumpV1BindingsForVerifiedRelease(compiler, target)
	require.NoError(t, err)
	require.False(t, releasedPower)
	require.NotNil(t, recovered)
	requireTableDumpJSONTypeOverloads(t, recovered, 0)
	expectedExpressions := tableDumpExpressions(stored)
	recoveredExpressions := tableDumpExpressions(recovered)
	require.Len(t, recoveredExpressions, len(expectedExpressions))
	for i := range expectedExpressions {
		require.True(t, proto.Equal(expectedExpressions[i].expr, recoveredExpressions[i].expr))
	}

	encoded, err := proto.Marshal(stored)
	require.NoError(t, err)
	var restored planpb.TableDef
	require.NoError(t, proto.Unmarshal(encoded, &restored))
	_, err = AnalyzeTableDumpBindings(compiler, &restored, &restored)
	require.NoError(t, err)
}
