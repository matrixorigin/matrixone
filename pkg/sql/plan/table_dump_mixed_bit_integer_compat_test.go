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
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func tableDumpDDLWithLegacyMixedBitInteger(t *testing.T, compiler *MockCompilerContext, ddl string) *pb.TableDef {
	t.Helper()
	original := compiler.GetContext()
	proc := compiler.GetProcess()
	originalProc := proc.Ctx
	compiler.SetContext(function.WithLegacyMixedBitIntegerBinding(original))
	proc.Ctx = function.WithLegacyMixedBitIntegerBinding(originalProc)
	defer compiler.SetContext(original)
	defer func() { proc.Ctx = originalProc }()
	return tableDumpDDLCreate(t, compiler, ddl)
}

func TestTableDumpMixedBitIntegerCompleteBindings(t *testing.T) {
	compiler := newTestCompiler(t, false)
	const ddl = `create table bits(i bigint primary key, v bit(64),
		g boolean as (v <=> 1) stored,
		h decimal(22,0) as (if(i > 0, v, i)) stored,
		d decimal(22,0) default (if(1,cast(1 as bit(64)),-1)),
		constraint ck check (v >= i), key k(g))`
	current := tableDumpDDLCreate(t, compiler, ddl)
	previous := tableDumpDDLWithLegacyMixedBitInteger(t, compiler, ddl)
	require.False(t, sameTableDumpBoundExpression(current.Cols[2].GeneratedCol.Expr, previous.Cols[2].GeneratedCol.Expr))
	require.False(t, sameTableDumpBoundExpression(current.Cols[3].GeneratedCol.Expr, previous.Cols[3].GeneratedCol.Expr))
	require.True(t, mustAnalyzeDumpBindings(t, compiler, current, previous))
	require.True(t, mustAnalyzeDumpBindings(t, compiler, previous, current))

	mixed := proto.Clone(previous).(*pb.TableDef)
	mixed.Cols[3].GeneratedCol = current.Cols[3].GeneratedCol
	before := proto.Clone(mixed).(*pb.TableDef)
	sensitive, historical, err := AnalyzeTableDumpWriteBindings(compiler, mixed)
	require.NoError(t, err)
	require.True(t, sensitive)
	require.True(t, historical)
	require.True(t, proto.Equal(before, mixed))
	require.True(t, mustAnalyzeDumpBindings(t, compiler, current, mixed))
	_, _, err = RecoverTableDumpV1Bindings(compiler, current)
	require.ErrorContains(t, err, "cannot verify persisted expression bindings")

	forged := proto.Clone(mixed).(*pb.TableDef)
	// No accepted old or new era uses a scaled DECIMAL cast at the
	// comparison boundary. Compare all metadata, not just function IDs.
	firstArg := forged.Cols[2].GeneratedCol.Expr.GetF().Args[0]
	firstArg.Typ.Scale++
	_, err = AnalyzeTableDumpBindings(compiler, current, forged)
	require.ErrorContains(t, err, "cannot verify bound generated expression g")
}

func TestTableDumpMixedBitIntegerVerifiedV1(t *testing.T) {
	compiler := newTestCompiler(t, false)
	const ddl = "create table bits(i int primary key,v bit(64),g boolean as (v>=i) stored,key k(g))"
	current := tableDumpDDLCreate(t, compiler, ddl)
	released := tableDumpDDLWithLegacyMixedBitInteger(t, compiler, ddl)

	recovered, _, err := RecoverTableDumpV1BindingsForVerifiedRelease(compiler, current)
	require.NoError(t, err)
	require.NotNil(t, recovered)
	require.True(t, sameTableDumpBoundExpression(released.Cols[2].GeneratedCol.Expr, recovered.Cols[2].GeneratedCol.Expr))
	_, _, err = RecoverTableDumpV1Bindings(compiler, current)
	require.ErrorContains(t, err, "cannot verify persisted expression bindings")

	unaffected := tableDumpDDLCreate(t, compiler,
		"create table bits(i int primary key,v bit(64),g boolean as (v<=cast(1 as bit(64))) stored)")
	sensitive, historical, err := AnalyzeTableDumpWriteBindings(compiler, unaffected)
	require.NoError(t, err)
	require.False(t, sensitive)
	require.False(t, historical)
	_, _, err = RecoverTableDumpV1Bindings(compiler, unaffected)
	require.NoError(t, err)
}

func TestTableDumpMixedBitIntegerLoweredComparison(t *testing.T) {
	compiler := newTestCompiler(t, false)
	const ddl = "create table bits(i bigint primary key,v bit(64),g int as (case v when -1 then 1 else 0 end) stored)"
	current := tableDumpDDLCreate(t, compiler, ddl)
	previous := tableDumpDDLWithLegacyMixedBitInteger(t, compiler, ddl)
	require.False(t, sameTableDumpBoundExpression(current.Cols[2].GeneratedCol.Expr, previous.Cols[2].GeneratedCol.Expr))
	require.True(t, mustAnalyzeDumpBindings(t, compiler, current, previous))
	_, _, err := RecoverTableDumpV1Bindings(compiler, current)
	require.ErrorContains(t, err, "cannot verify persisted expression bindings")
}

// The protobuf bytes below are the g metadata read from mo_columns after
// authoring these declarations on official v4.2.9 (git_version 6c05e42).
func TestTableDumpReleasedMixedBitIntegerCatalogWire(t *testing.T) {
	compiler := newTestCompiler(t, false)
	for _, tc := range []struct {
		name, columns, wire string
		column              int
	}{
		{"nsi", "i int primary key,v bit(64),g boolean as (v>=i) stored,key k(g)", "0A7C0A02080A3A760A0A20808080803042023E3D12340A02081C3A2E0A0D2080808080D00242046361737412150A0F080B204028FFFFFFFFFFFFFFFFFF012A02100112060A02081C5A0012320A02081C3A2C0A0D2080808080D00242046361737412130A0F0816202028FFFFFFFFFFFFFFFFFF012A0012060A02081C5A0012082876203E3D2069291801", 2},
		{"nse", "i bigint primary key,v bit(64),g boolean as (v<=>1) stored,key k(g)", "0A580A04080A10013A500A0C2080808080E03242033C3D3E12340A0208173A2E0A0D2080808080D00242046361737412150A0F080B204028FFFFFFFFFFFFFFFFFF012A02100112060A0208175A00120A0A040817100112022801120776203C3D3E20311801", 2},
		{"nif", "i bigint primary key,v bit(64),g decimal(22,0) as (if(i=1,v,i)) stored,key k(g)", "0AB2010A04082120163AA9010A0D2080808080D002420463617374128D010A0208173A86010A0B2080808080900E42026966122C0A02080A3A260A0342013D12130A0F0817204028FFFFFFFFFFFFFFFFFF012A00120A0A04081710011202280112340A0208173A2E0A0D2080808080D00242046361737412150A0F080B204028FFFFFFFFFFFFFFFFFF012A02100112060A0208175A0012130A0F0817204028FFFFFFFFFFFFFFFFFF012A0012080A04082120165A00120F69662869203D20312C20762C2069291801", 2},
		{"between_null", "id bigint primary key,j bigint,v bit(64),pad varchar(16),g boolean as(j between v and null) stored", "0AA6010A02080A3A9F010A0F20808080806042076265747765656E12150A0F0817204028FFFFFFFFFFFFFFFFFF012A02100112340A0208173A2E0A0D2080808080D00242046361737412150A0F080B204028FFFFFFFFFFFFFFFFFF012A02100212060A0208175A00123F0A0F0817204028FFFFFFFFFFFFFFFFFF013A2C0A0D2080808080D00242046361737412060A001202080112130A0F0817204028FFFFFFFFFFFFFFFFFF015A001216286A206265747765656E207620616E64206E756C6C291801", 4},
		{"dreal", "i int primary key,g decimal(22,0) default (if(1,cast(1 as bit(64)),-1))", "0A0F0A0608211001201612059201020801121F28696628312C206361737428312061732062697428363429292C202D3129291801", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			target := tableDumpDDLCreate(t, compiler, "create table "+tc.name+"("+tc.columns+")")
			released := proto.Clone(target).(*pb.TableDef)
			wire, err := hex.DecodeString(tc.wire)
			require.NoError(t, err)
			col := released.Cols[tc.column]
			if col.GeneratedCol != nil {
				col.GeneratedCol = &pb.GeneratedCol{}
				require.NoError(t, col.GeneratedCol.Unmarshal(wire))
			} else {
				col.Default = &pb.Default{}
				require.NoError(t, col.Default.Unmarshal(wire))
			}
			before := proto.Clone(released).(*pb.TableDef)
			mustAnalyzeDumpBindings(t, compiler, target, released)
			require.True(t, proto.Equal(before, released))
			if tc.name == "dreal" {
				recovered, _, err := RecoverTableDumpV1BindingsForVerifiedRelease(compiler, target)
				require.NoError(t, err)
				require.NotNil(t, recovered)
				require.True(t, proto.Equal(col.Default.Expr, recovered.Cols[tc.column].Default.Expr),
					"the folded default must keep the released value and metadata")
			}
		})
	}
}

func TestTableDumpMixedBitIntegerBetweenNullBound(t *testing.T) {
	compiler := newTestCompiler(t, false)
	const ddl = "create table bits(i bigint primary key,v bit(64),g boolean as (i between v and null) stored,key k(g))"
	current := tableDumpDDLCreate(t, compiler, ddl)
	released := tableDumpDDLWithLegacyMixedBitInteger(t, compiler, ddl)
	old := released.Cols[2].GeneratedCol.Expr
	require.False(t, sameTableDumpBoundExpression(current.Cols[2].GeneratedCol.Expr, old))

	sensitive, historical, err := AnalyzeTableDumpWriteBindings(compiler, released)
	require.NoError(t, err)
	require.True(t, sensitive)
	require.True(t, historical)
	require.True(t, mustAnalyzeDumpBindings(t, compiler, current, released))

	recovered, _, err := RecoverTableDumpV1BindingsForVerifiedRelease(compiler, current)
	require.NoError(t, err)
	require.True(t, sameTableDumpBoundExpression(recovered.Cols[2].GeneratedCol.Expr, old))
	_, _, err = RecoverTableDumpV1Bindings(compiler, current)
	require.ErrorContains(t, err, "cannot verify persisted expression bindings")
}
