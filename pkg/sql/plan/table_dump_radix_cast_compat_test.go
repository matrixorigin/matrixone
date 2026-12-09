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

	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"

	"github.com/gogo/protobuf/proto"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

// tableDumpRadixCastPrepatchFixture preserves, byte-for-byte, the prepatch
// planner's bound TableDef for a table whose DEFAULT and generated column
// spell cast(HEX literal AS DECIMAL). It was authored by the actual base
// planner on pinned prepatch main d9a43b3156dd6ee54f14bdd4197071e522efd285
// and captured in the repository's canonical table-dump testdata wire format
// (a JSON map of protobuf wire bytes; captured file sha256
// 5f4bab3262b04377207a63552fca6074972d2b2c41ac69ad7fd63f9ce2af2d3c). Holding
// the exact preserved bytes in this narrowly scoped fixture constant keeps the
// changed source visible to the official full-input SCA selector.
const tableDumpRadixCastPrepatchFixture = `{"legacy_radix_cast":"EgxyYWRpeF9sZWdhY3kiIBIBYSABKg8IFiAgKP///////////wEwAToAaAGaAQFhIkwIARIBZCABKgYIICAEKAQ6NwoUCggIIBABIAQoBBIIigECCEHoAQESHShjYXN0KDB4NDEgYXMgZGVjaW1hbCg0LCA0KSkpGAGaAQFkInsIAhIBZyABKgYIICAEKAQ6AhgBmgEBZ6IBYQpACggIIBABIAQoBDo0Cg0ggYCAgNACQgRjYXN0EhUKCAg9EAEgAUABEglaAUHIAQHgAQMSDAoICCAQASAEKARaABIbY2FzdCgweDQxIGFzIGRlY2ltYWwoNCwgNCkpGAFaBiIBYSoBYcoB3AEK2QEKDAoHcmVsa2luZBIBcgrIAQoNcmVsX2NyZWF0ZXNxbBK2AWNyZWF0ZSB0YWJsZSBgcmFkaXhfbGVnYWN5YCAoYGFgIGludCBwcmltYXJ5IGtleSwgYGRgIGRlY2ltYWwoNCwgNCkgZGVmYXVsdCAoY2FzdCgweDQxIGFzIGRlY2ltYWwoNCwgNCkpKSwgYGdgIGRlY2ltYWwoNCwgNCkgZ2VuZXJhdGVkIGFsd2F5cyBhcyAoY2FzdCgweDQxIGFzIGRlY2ltYWwoNCwgNCkpKSBzdG9yZWQpuAID"}`

// A genuine historical tree must export and verify unchanged. New DDL uses
// the magnitude, and the complete bound payload distinguishes the two eras.
func TestTableDumpRadixCastPrepatchDefinitionVsRebind(t *testing.T) {
	var fixtures map[string][]byte
	require.NoError(t, json.Unmarshal([]byte(tableDumpRadixCastPrepatchFixture), &fixtures))
	wire, ok := fixtures["legacy_radix_cast"]
	require.True(t, ok)
	var source pb.TableDef
	require.NoError(t, source.Unmarshal(wire))
	before := proto.Clone(&source).(*pb.TableDef)
	compiler := NewMockCompilerContext(false, newPlanTestProcess(t))

	sensitive, err := AnalyzeTableDumpBindings(compiler, &source, &source)
	require.True(t, sensitive, "radix-origin archives must retain the bound payload")
	require.NoError(t, err, "an original valid prepatch schema must pass the export analysis")
	require.True(t, proto.Equal(before, &source), "analysis must preserve catalog bytes")

	restored := DeepCopyTableDef(before, true)
	target := DeepCopyTableDef(before, true)
	_, err = AnalyzeTableDumpBindings(compiler, target, restored)
	require.NoError(t, err, "an original valid prepatch payload must pass restored-dump verification")

	// The historical v1 policy can replay the genuinely released narrow
	// declaration, while a new author must reject that out-of-range cast.
	const narrowDDL = "create table radix_legacy(a int primary key, d decimal(4,4) default (cast(x'41' as decimal(4,4))), g decimal(4,4) as (cast(x'41' as decimal(4,4))) stored)"
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, narrowDDL, 1)
	require.NoError(t, err)
	defer stmt.Free()
	_, err = BuildPlan(compiler, stmt, false, nil)
	require.Error(t, err)
	original := compiler.GetContext()
	compiler.SetContext(WithTableDumpRadixReplay(original, false))
	legacy := tableDumpDDLCreate(t, compiler, narrowDDL)
	compiler.SetContext(original)
	require.True(t, sameTableDumpBoundExpression(before.Cols[1].Default.Expr, legacy.Cols[1].Default.Expr))
	_, _, err = RecoverTableDumpV1Bindings(compiler, legacy)
	require.NoError(t, err)

	const wideDDL = "create table radix_current(a int primary key, d decimal(6,4) default (cast(x'41' as decimal(6,4))), g decimal(6,4) as (cast(b'1000001' as decimal(6,4))) stored)"
	def := tableDumpDDLCreate(t, compiler, wideDDL)
	sensitive, err = AnalyzeTableDumpBindings(compiler, def, def)
	require.NoError(t, err)
	require.True(t, sensitive)
	compiler.SetContext(function.WithPersistedRadixBinding(original, true))
	old := tableDumpDDLCreate(t, compiler, wideDDL)
	compiler.SetContext(original)
	require.False(t, sameTableDumpBoundExpression(old.Cols[1].Default.Expr, def.Cols[1].Default.Expr))
	_, err = AnalyzeTableDumpBindings(compiler, old, def)
	require.NoError(t, err)
	_, err = AnalyzeTableDumpBindings(compiler, def, old)
	require.NoError(t, err)
	recovered, _, err := RecoverTableDumpV1Bindings(compiler, def)
	require.NoError(t, err)
	require.NotNil(t, recovered, "a same-declaration new target must restore v1's historical expressions")
	require.True(t, sameTableDumpBoundExpression(old.Cols[1].Default.Expr, recovered.Cols[1].Default.Expr))
	require.True(t, sameTableDumpBoundExpression(old.Cols[2].GeneratedCol.Expr, recovered.Cols[2].GeneratedCol.Expr))

	forged := DeepCopyTableDef(before, true)
	forged.Cols[1].Default.Expr = makePlan2Int64ConstExprWithType(71)
	_, err = AnalyzeTableDumpBindings(compiler, forged, forged)
	require.ErrorContains(t, err, "cannot verify bound default expression d",
		"a forged or mismatched manifest must remain rejected")
}

// These exact Default/GeneratedCol protobufs were read from mo_columns on
// a database created by the released v4.2.9 binary and reopened by current
// main. They predate the binary-literal provenance and folded string-source
// metadata. An upgraded table can mix them with newly authored magnitude
// expressions after ALTER; DUMP must accept each authentic complete tree.
func TestTableDumpReleasedRadixCatalogWire(t *testing.T) {
	compiler := NewMockCompilerContext(false, newPlanTestProcess(t))
	def := tableDumpDDLCreate(t, compiler,
		"create table t(id int primary key, d decimal(6,4) default (cast(0x41 as decimal(6,4))), g decimal(6,4) as (cast(0x41 as decimal(6,4))) stored, new_d decimal(6,4) default (cast(0x41 as decimal(6,4))))")
	d, err := hex.DecodeString("0A110A08082010012006280412058A01020841121D2863617374283078343120617320646563696D616C28362C20342929291801")
	require.NoError(t, err)
	g, err := hex.DecodeString("0A3B0A0808201001200628043A2F0A0D2081808080D00242046361737412100A06083D1001200112065A0141C80101120C0A0808201001200628045A00121B63617374283078343120617320646563696D616C28362C203429291801")
	require.NoError(t, err)
	require.NoError(t, def.Cols[1].Default.Unmarshal(d))
	require.NoError(t, def.Cols[2].GeneratedCol.Unmarshal(g))
	before := proto.Clone(def).(*pb.TableDef)
	sensitive, err := AnalyzeTableDumpBindings(compiler, def, def)
	require.NoError(t, err)
	require.True(t, sensitive)
	require.True(t, proto.Equal(before, def))
	target := tableDumpDDLCreate(t, compiler,
		"create table t(id int primary key, d decimal(6,4) default (cast(0x41 as decimal(6,4))), g decimal(6,4) as (cast(0x41 as decimal(6,4))) stored, new_d decimal(6,4) default (cast(0x41 as decimal(6,4))))")
	_, err = AnalyzeTableDumpBindings(compiler, target, def)
	require.NoError(t, err)
	forged := DeepCopyTableDef(def, true)
	forged.Cols[1].Default.Expr.GetLit().GetDecimal64Val().A = 66
	_, err = AnalyzeTableDumpBindings(compiler, target, forged)
	require.ErrorContains(t, err, "cannot verify bound default expression d")
}
