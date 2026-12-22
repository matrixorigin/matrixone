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
	"encoding/json"
	"testing"

	"github.com/gogo/protobuf/proto"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

const tableDumpDatetimeFractionalDDL = "create table legacy_datetime_fractional(id int primary key, u datetime(0), constraint fractional_boundary check(u < '2024-01-01 00:00:00.4'))"

// This complete TableDef was authored by the actual pre-PR planner at
// a819a04f07523337ffe2ed4ba68e4a0d1bc12da1. Its implicit literal cast has
// DATETIME scale zero; current DDL correctly binds the same origin at scale six.
const tableDumpDatetimeFractionalPrepatchFixture = `{"legacy_datetime_fractional":"EhpsZWdhY3lfZGF0ZXRpbWVfZnJhY3Rpb25hbCIiEgJpZCABKg8IFiAgKP///////////wEwAToAaAGaAQJpZCITCAESAXUgASoCCDQ6AhgBmgEBdVoIIgJpZCoCaWR6mAEKE2ZyYWN0aW9uYWxfYm91bmRhcnkSYgoCCAo6XAoJIICAgIBAQgE8EggKAgg0KgIQARJFCgIINDo/Cg0ggICAgNACQgRjYXN0EiYKCAg9EAEgFUADEhpaFTIwMjQtMDEtMDEgMDA6MDA6MDAuNOABARIGCgIINFoAGh1gdWAgPCAnMjAyNC0wMS0wMSAwMDowMDowMC40J8oBwwEKwAEKDAoHcmVsa2luZBIBcgqvAQoNcmVsX2NyZWF0ZXNxbBKdAWNyZWF0ZSB0YWJsZSBgbGVnYWN5X2RhdGV0aW1lX2ZyYWN0aW9uYWxgIChgaWRgIGludCBwcmltYXJ5IGtleSwgYHVgIGRhdGV0aW1lLCBjb25zdHJhaW50IGZyYWN0aW9uYWxfYm91bmRhcnkgY2hlY2sgKGB1YCA8ICcyMDI0LTAxLTAxIDAwOjAwOjAwLjQnKSBlbmZvcmNlZCm4AgM="}`

func readTableDumpDatetimeFractionalPrepatch(t *testing.T) *planpb.TableDef {
	t.Helper()
	var fixtures map[string][]byte
	require.NoError(t, json.Unmarshal([]byte(tableDumpDatetimeFractionalPrepatchFixture), &fixtures))
	wire := fixtures["legacy_datetime_fractional"]
	require.NotEmpty(t, wire)
	var def planpb.TableDef
	require.NoError(t, def.Unmarshal(wire))
	return &def
}

func TestTableDumpDatetimeFractionalPrepatchDefinitionVsRebind(t *testing.T) {
	source := readTableDumpDatetimeFractionalPrepatch(t)
	before := proto.Clone(source).(*planpb.TableDef)
	compiler := NewMockCompilerContext(false, newPlanTestProcess(t))

	sensitive, err := AnalyzeTableDumpBindings(compiler, source, source)
	require.NoError(t, err, "DUMP must verify the authentic pre-PR expression")
	require.True(t, sensitive, "the two bindings must retain their exact payload")
	require.True(t, proto.Equal(before, source), "verification must preserve catalog bytes")

	current := tableDumpDDLCreate(t, compiler, tableDumpDatetimeFractionalDDL)
	currentBefore := proto.Clone(current).(*planpb.TableDef)
	oldCast := before.Checks[0].Check.GetF().Args[1]
	newCast := current.Checks[0].Check.GetF().Args[1]
	require.Zero(t, oldCast.Typ.Scale)
	require.Equal(t, int32(6), newCast.Typ.Scale)
	require.False(t, sameTableDumpBoundExpression(oldCast, newCast))

	for _, pair := range [][2]*planpb.TableDef{{before, current}, {current, before}} {
		_, err = AnalyzeTableDumpBindings(compiler, pair[0], pair[1])
		require.NoError(t, err, "exact old and new bound payloads must both restore")
	}
	require.True(t, proto.Equal(currentBefore, current), "fresh definition verification must not mutate its payload")
	restored := DeepCopyTableDef(before, true)
	_, err = AnalyzeTableDumpBindings(compiler, current, restored)
	require.NoError(t, err)
	require.True(t, proto.Equal(before.Checks[0].Check, restored.Checks[0].Check),
		"restore must retain the historical CHECK write semantics")
}

func TestTableDumpDatetimeFractionalBindingModes(t *testing.T) {
	historical := readTableDumpDatetimeFractionalPrepatch(t)
	compiler := NewMockCompilerContext(false, newPlanTestProcess(t))
	current := tableDumpDDLCreate(t, compiler, tableDumpDatetimeFractionalDDL)
	items := tableDumpExpressions(current)
	require.Len(t, items, 1)
	stmt, ast, _, err := parseTableDumpExpression(t.Context(), items[0].origin, "")
	require.NoError(t, err)
	defer stmt.Free()

	rebound, err := bindTableDumpExpression(compiler, current, items[0], ast, 0, tableDumpBindingCurrent, &tableDumpDefaultSession{})
	require.NoError(t, err)
	require.True(t, sameTableDumpBoundExpression(current.Checks[0].Check, rebound))
	legacy, err := bindTableDumpExpression(compiler, current, items[0], ast, 0, tableDumpBindingPreDatetimeFractionalComparison, &tableDumpDefaultSession{})
	require.NoError(t, err)
	require.True(t, sameTableDumpBoundExpression(historical.Checks[0].Check, legacy))
	require.False(t, sameTableDumpBoundExpression(rebound, legacy))

	recovered, _, err := RecoverTableDumpV1Bindings(compiler, current)
	require.ErrorContains(t, err, "legacy table dump cannot verify persisted expression bindings")
	require.Nil(t, recovered, "SQL alone cannot choose between old and new write semantics")
}

func TestTableDumpDatetimeFractionalRejectsUnprovenBindings(t *testing.T) {
	source := readTableDumpDatetimeFractionalPrepatch(t)
	compiler := NewMockCompilerContext(false, newPlanTestProcess(t))
	unrelated := tableDumpDDLCreate(t, compiler,
		"create table legacy_datetime_fractional(id int primary key, u datetime(0), constraint fractional_boundary check(u < '2024-01-01 00:00:01'))")

	for _, tc := range []struct {
		name   string
		mutate func(*planpb.TableDef)
	}{
		{name: "forged literal", mutate: func(def *planpb.TableDef) {
			literal := def.Checks[0].Check.GetF().Args[1].GetF().Args[0].GetLit()
			literal.Value = &planpb.Literal_Sval{Sval: "2024-01-01 00:00:00.5"}
		}},
		{name: "unrelated expression", mutate: func(def *planpb.TableDef) {
			def.Checks[0].Check = proto.Clone(unrelated.Checks[0].Check).(*planpb.Expr)
		}},
		{name: "malformed cast", mutate: func(def *planpb.TableDef) {
			def.Checks[0].Check.GetF().Args[1].GetF().Args = nil
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			forged := DeepCopyTableDef(source, true)
			tc.mutate(forged)
			before := proto.Clone(forged).(*planpb.TableDef)
			_, err := AnalyzeTableDumpBindings(compiler, forged, forged)
			require.ErrorContains(t, err, "cannot verify bound check expression fractional_boundary")
			require.True(t, proto.Equal(before, forged), "rejection must not normalize the supplied payload")
		})
	}
}

func TestTableDumpDatetimeFractionalBinaryHexRoundTrip(t *testing.T) {
	const ddl = "create table legacy_datetime_fractional_binary(id int primary key, u datetime(0), constraint fractional_binary_boundary check(u < _binary '2024-01-01 00:00:00.4'))"
	const literalText = "2024-01-01 00:00:00.4"

	compiler := NewMockCompilerContext(false, newPlanTestProcess(t))
	current := tableDumpDDLCreate(t, compiler, ddl)
	items := tableDumpExpressions(current)
	require.Len(t, items, 1)
	stmt, ast, _, err := parseTableDumpExpression(t.Context(), items[0].origin, "")
	require.NoError(t, err)
	defer stmt.Free()

	comparison, ok := ast.(*tree.ComparisonExpr)
	require.True(t, ok)
	literal, ok := comparison.Right.(*tree.NumVal)
	require.True(t, ok)
	require.Equal(t, tree.P_ScoreBinaryHexnum, literal.ValType,
		"the released formatter replays a binary string as a hexadecimal introducer")
	encoded := literal.String()
	require.GreaterOrEqual(t, len(encoded), 2)
	require.Equal(t, "0x", encoded[:2])
	decoded, err := hex.DecodeString(encoded[2:])
	require.NoError(t, err)
	require.Equal(t, literalText, string(decoded))

	legacy, err := bindTableDumpExpression(compiler, current, items[0], ast, 0,
		tableDumpBindingPreDatetimeFractionalComparison, &tableDumpDefaultSession{})
	require.NoError(t, err)
	historical := DeepCopyTableDef(current, true)
	historical.Checks[0].Check = legacy
	oldCast := historical.Checks[0].Check.GetF().Args[1]
	newCast := current.Checks[0].Check.GetF().Args[1]
	require.Zero(t, oldCast.Typ.Scale)
	require.Equal(t, int32(6), newCast.Typ.Scale)
	require.False(t, sameTableDumpBoundExpression(oldCast, newCast))
	require.Equal(t, planpb.StringLiteralForm_STRING_LITERAL_BINARY_INTRODUCER,
		oldCast.GetF().Args[0].GetLit().LiteralForm)
	require.Equal(t, literalText, oldCast.GetF().Args[0].GetLit().GetSval())

	historicalBefore := proto.Clone(historical).(*planpb.TableDef)
	sensitive, err := AnalyzeTableDumpBindings(compiler, historical, historical)
	require.NoError(t, err, "DUMP must verify a historical binary-introducer expression")
	require.True(t, sensitive)
	require.True(t, proto.Equal(historicalBefore, historical),
		"verification must preserve the historical catalog bytes")

	currentBefore := proto.Clone(current).(*planpb.TableDef)
	for _, pair := range [][2]*planpb.TableDef{
		{current, current},
		{historical, current},
		{current, historical},
	} {
		target := DeepCopyTableDef(pair[0], true)
		supplied := DeepCopyTableDef(pair[1], true)
		_, err = AnalyzeTableDumpBindings(compiler, target, supplied)
		require.NoError(t, err, "fresh and historical bound payloads must both restore")
	}
	require.True(t, proto.Equal(currentBefore, current),
		"fresh definition verification must not mutate its payload")
	restored := DeepCopyTableDef(historical, true)
	_, err = AnalyzeTableDumpBindings(compiler, current, restored)
	require.NoError(t, err)
	require.True(t, proto.Equal(historical.Checks[0].Check, restored.Checks[0].Check),
		"restore must retain the historical binary CHECK write semantics")

	for _, tc := range []struct {
		name   string
		mutate func(*planpb.TableDef)
	}{
		{name: "forged decoded literal", mutate: func(def *planpb.TableDef) {
			lit := def.Checks[0].Check.GetF().Args[1].GetF().Args[0].GetLit()
			lit.Value = &planpb.Literal_Sval{Sval: "2024-01-01 00:00:00.5"}
		}},
		{name: "malformed cast", mutate: func(def *planpb.TableDef) {
			def.Checks[0].Check.GetF().Args[1].GetF().Args = nil
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			forged := DeepCopyTableDef(historical, true)
			tc.mutate(forged)
			before := proto.Clone(forged).(*planpb.TableDef)
			_, err := AnalyzeTableDumpBindings(compiler, forged, forged)
			require.ErrorContains(t, err, "cannot verify bound check expression fractional_binary_boundary")
			require.True(t, proto.Equal(before, forged),
				"rejection must not normalize the supplied payload")
		})
	}
}
