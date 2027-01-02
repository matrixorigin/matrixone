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
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func TestTableDumpReleasedCompactDateCatalogWire(t *testing.T) {
	compiler := newTestCompiler(t, false)
	const ddl = "create table t(id int primary key, v varchar(12), d date as(cast(v as date)) stored, e date as(cast(v as date)) stored, unique key uk(d))"
	target := tableDumpDDLCreate(t, compiler, ddl)
	require.Equal(t, function.EncodeOverloadID(function.CAST, function.CompactDateCastOverload),
		target.Cols[2].GeneratedCol.Expr.GetF().Func.Obj)
	require.False(t, target.Cols[2].GeneratedCol.Expr.Typ.NotNullable)

	// attr_generated read byte-for-byte from mo_columns in v4.2.9
	// (6c05e42), before it was reopened by main. This release used
	// CAST.0 with no SyntaxExplicitCast metadata.
	wire, err := hex.DecodeString("0A290A0208323A230A0D2080808080D002420463617374120A0A04083D200C2A02100112060A0208325A00120F6361737428762061732064617465291801")
	require.NoError(t, err)
	mixed := DeepCopyTableDef(target, true)
	var historical planpb.GeneratedCol
	require.NoError(t, historical.Unmarshal(wire))
	mixed.Cols[2].GeneratedCol = &historical
	require.Equal(t, function.EncodeOverloadID(function.CAST, 0), mixed.Cols[2].GeneratedCol.Expr.GetF().Func.Obj)
	before := proto.Clone(mixed).(*planpb.TableDef)
	t.Run("public CREATE round trip", func(t *testing.T) {
		sql, stmt, _, _, err := ConstructCreateTableSQLWithDependencies(compiler, target, nil)
		require.NoError(t, err)
		stmt.Free()
		rebuilt := tableDumpDDLCreate(t, compiler, sql)
		require.True(t, sameTableDumpBoundExpression(target.Cols[2].GeneratedCol.Expr, rebuilt.Cols[2].GeneratedCol.Expr))

		// Context-free SQL consumers and SHOW must both refuse lossy replay.
		sql, stmt, err = ConstructCreateTableSQL(nil, mixed, nil, false, nil)
		require.ErrorContains(t, err, "generated column d")
		require.Empty(t, sql)
		require.Nil(t, stmt)
		sql, stmt, _, _, err = ConstructCreateTableSQLWithDependencies(compiler, mixed, nil)
		require.ErrorContains(t, err, "generated column d")
		require.Empty(t, sql)
		require.Nil(t, stmt)
		_, err = ConstructCreateTableSQLForDump(mixed)
		require.NoError(t, err)
		_, err = ConstructCreateTableSQLForSchemaHash(mixed)
		require.NoError(t, err)
		require.True(t, proto.Equal(before, mixed))
	})

	t.Run("instant ADD preserves the bound expression", func(t *testing.T) {
		stmt := mustParseStmt(t, t.Context(), "alter table t add column c int, algorithm=instant")
		defer stmt.Free()
		p, err := buildInstantAddColumn(stmt.(*tree.AlterTable), compiler, "tpch", mixed)
		require.NoError(t, err)
		updated := p.GetDdl().GetAlterTable().CopyTableDef
		require.True(t, proto.Equal(&historical, updated.Cols[2].GeneratedCol))
		_, _, err = ConstructCreateTableSQL(nil, updated, nil, false, nil)
		require.ErrorContains(t, err, "generated column d")
	})

	sensitive, historicalDateCast, err := AnalyzeTableDumpWriteBindings(compiler, target)
	require.NoError(t, err)
	require.True(t, sensitive, "current text-to-DATE expressions need bound trees")
	require.False(t, historicalDateCast, "current definitions do not need the historical CREATE preflight")
	sensitive, historicalDateCast, err = AnalyzeTableDumpWriteBindings(compiler, mixed)
	require.NoError(t, err)
	require.True(t, sensitive, "an upgraded table with a new definition must include bound trees")
	require.True(t, historicalDateCast, "publishing a historical binding requires the reader's CREATE proof")
	require.True(t, proto.Equal(before, mixed), "proof does not modify received records")
	sensitive, err = AnalyzeTableDumpBindings(compiler, target, mixed)
	require.NoError(t, err)
	require.True(t, sensitive, "mixed bound archive can be recovered without rebinding its old cast")

	recovered, _, err := RecoverTableDumpV1Bindings(compiler, target)
	require.NoError(t, err)
	require.NotNil(t, recovered)
	require.Equal(t, function.EncodeOverloadID(function.CAST, 0), recovered.Cols[2].GeneratedCol.Expr.GetF().Func.Obj)
	require.True(t, recovered.Cols[2].GeneratedCol.Expr.GetF().GetSyntaxExplicitCast(),
		"unqualified SQL-only v1 replays the historic semantics, retaining current-only provenance")
	released, _, err := RecoverTableDumpV1BindingsForVerifiedRelease(compiler, target)
	require.NoError(t, err)
	require.NotNil(t, released)
	require.True(t, sameTableDumpBoundExpression(mixed.Cols[2].GeneratedCol.Expr, released.Cols[2].GeneratedCol.Expr),
		"qualified v1 recreates the released metadata and identity")

	forged := DeepCopyTableDef(mixed, true)
	forged.Cols[2].GeneratedCol.Expr.GetF().Func.Obj = function.EncodeOverloadID(function.CAST, 12)
	_, err = AnalyzeTableDumpBindings(compiler, target, forged)
	require.ErrorContains(t, err, "cannot verify bound generated expression d")

	forged = DeepCopyTableDef(mixed, true)
	forged.Cols[2].GeneratedCol.Expr.GetF().Args[0].Typ.Width++
	_, err = AnalyzeTableDumpBindings(compiler, target, forged)
	require.ErrorContains(t, err, "cannot verify bound generated expression d")
}

func TestTableDumpCompactDateAndMixedBitBindings(t *testing.T) {
	compiler := newTestCompiler(t, false)
	const ddl = "create table t(i int primary key, b bit(64), v varchar(12), d date as (if(b >= i, cast(v as date), null)) stored)"
	current := tableDumpDDLCreate(t, compiler, ddl)
	legacyBit := tableDumpDDLWithLegacyMixedBitInteger(t, compiler, ddl)
	// A table created before both changes needs both historical bindings
	// in the same expression, even after its bound archive is reloaded.
	_, _, err := RecoverTableDumpV1Bindings(compiler, current)
	require.ErrorContains(t, err, "cannot verify persisted expression bindings")
	legacy, _, err := RecoverTableDumpV1BindingsForVerifiedRelease(compiler, current)
	require.NoError(t, err)
	require.NotNil(t, legacy)
	require.False(t, sameTableDumpBoundExpression(legacyBit.Cols[3].GeneratedCol.Expr, legacy.Cols[3].GeneratedCol.Expr))
	require.True(t, mustAnalyzeDumpBindings(t, compiler, current, legacy))
	sensitive, replay, err := AnalyzeTableDumpWriteBindings(compiler, legacy)
	require.NoError(t, err)
	require.True(t, sensitive)
	require.True(t, replay)
}

func TestTableDumpGeneratedDateCastReplay(t *testing.T) {
	compiler := newTestCompiler(t, false)
	for _, ddl := range []string{
		"create table t(i int primary key, v varchar(12), d date as (v) stored)",
		"create table t(i int primary key, v varchar(12), d date as (if(cast(v as date) is null, v, '2000-01-01')) virtual)",
		"create table t(i int primary key, v varchar(12), d int as (year(cast(v as date))) virtual)",
	} {
		target := tableDumpDDLCreate(t, compiler, ddl)
		sql, _, err := ConstructCreateTableSQL(nil, target, nil, false, nil)
		require.NoError(t, err)
		rebuilt := tableDumpDDLCreate(t, compiler, sql)
		require.True(t, sameTableDumpBoundExpression(target.Cols[2].GeneratedCol.Expr, rebuilt.Cols[2].GeneratedCol.Expr), sql)
	}
	const ddl = "create table t(i int primary key, v varchar(12), d int as (year(cast(v as date))) virtual)"
	legacy, _, err := RecoverTableDumpV1Bindings(compiler, tableDumpDDLCreate(t, compiler, ddl))
	require.NoError(t, err)
	require.NotNil(t, legacy)
	_, _, err = ConstructCreateTableSQL(nil, legacy, nil, false, nil)
	require.ErrorContains(t, err, "generated column d")
}
