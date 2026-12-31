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

package plan

import (
	"context"
	"testing"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

// TIME() string generated expressions keep the row-local NULL synthesis
// contract for new bindings. The current catalog shape verifies through the
// real dump-binding consumer, and the historical cross-era restore (the
// pre-8dd NOT NULL metadata) plus the protective exact-tree rejection are
// covered on the released literal shape below, which review 5688430687
// deliberately keeps fraction-free to avoid preexisting precision rebind
// differences of the column-referencing form.
func TestTableDumpTimeStringNullabilityEra(t *testing.T) {
	compiler := newTestCompiler(t, false)
	compiler.tables["gtime"] = &plan.TableDef{Name: "gtime"}
	const ddl = "create table gtime(a varchar(25) not null,g time(0) generated always as (time(a)) stored)"
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, ddl, 1)
	require.NoError(t, err)
	defer stmt.Free()
	build := func(ctx context.Context) *plan.TableDef {
		built := mustBuildPlan(t, tableDumpBindContext{CompilerContext: compiler, ctx: ctx, increment: 4}, stmt)
		return built.GetDdl().GetCreateTable().GetTableDef()
	}
	generated := func(def *plan.TableDef) *plan.Expr {
		return def.Cols[1].GetGeneratedCol().GetExpr()
	}

	current := build(compiler.GetContext())
	// New bindings infer the row-local NULL synthesis contract.
	require.False(t, generated(current).Typ.NotNullable)

	// The production dump flow re-verifies the current catalog def against
	// itself through the current binding era.
	mustAnalyzeDumpBindings(t, compiler, current, current)
}

// TestTableDumpTimeLiteralNullabilityEra covers the exact released shape from
// review 5688430687: the fraction-free TIME('12:00:00') generated expression
// that the 9ebefa5bc1 catalog persisted with NOT NULL metadata.
func TestTableDumpTimeLiteralNullabilityEra(t *testing.T) {
	compiler := newTestCompiler(t, false)
	compiler.tables["ltime"] = &plan.TableDef{Name: "ltime"}
	const ddl = "create table ltime(g time(0) generated always as (time('12:00:00')) stored)"
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, ddl, 1)
	require.NoError(t, err)
	defer stmt.Free()
	bind := func() *plan.TableDef {
		built := mustBuildPlan(t, tableDumpBindContext{CompilerContext: compiler, ctx: compiler.GetContext(), increment: 4}, stmt)
		return built.GetDdl().GetCreateTable().GetTableDef()
	}
	literal := bind()
	gen := literal.Cols[0].GetGeneratedCol().GetExpr()
	require.NotNil(t, gen.GetF(), "catalog generated expressions keep the bound function node")
	require.False(t, gen.Typ.NotNullable)
	mustAnalyzeDumpBindings(t, compiler, literal, literal)

	// An old persisted catalog shipped this function node with the pre-8dd
	// NOT NULL metadata. The dump consumer must re-bind it through the
	// historical era instead of rejecting a legitimate generated expression.
	persisted := proto.Clone(literal).(*plan.TableDef)
	saved := persisted.Cols[0].GetGeneratedCol().GetExpr()
	saved.GetF().Func.Obj = function.EncodeOverloadID(function.TIME, 5)
	// The nullable era also saved overload 5 before compact text changed.
	mustAnalyzeDumpBindings(t, compiler, persisted, persisted)
	saved.Typ.NotNullable = true
	mustAnalyzeDumpBindings(t, compiler, persisted, persisted)

	// Exact-tree comparison still rejects forged mixed metadata: a stored
	// tree whose argument nullability no binding era ever produced.
	forged := proto.Clone(persisted).(*plan.TableDef)
	arg := forged.Cols[0].GetGeneratedCol().GetExpr().GetF().Args[0]
	arg.Typ.NotNullable = !arg.Typ.NotNullable
	_, err = AnalyzeTableDumpBindings(compiler, forged, forged)
	require.ErrorContains(t, err, "table dump cannot verify bound")
}

// TestTableDumpTimeIntermediateEraCombined covers the post-8dd, pre-TIME-fix
// binding window from review 5690666502: released catalogs persisted combined
// CHECK expressions whose TIME() string node is NOT NULL while the DATE
// string conversion is already nullable. Neither the current era nor the
// pre-8dd era reproduces that mixed tree; the dump consumer must re-verify it
// through an independent intermediate era.
func TestTableDumpTimeIntermediateEraCombined(t *testing.T) {
	compiler := newTestCompiler(t, false)
	compiler.tables["ck"] = &plan.TableDef{Name: "ck"}
	const ddl = "create table ck(a int,check(time('12:00:00') is not null and date('2024-01-01') is not null))"
	stmt := mustParseStmt(t, t.Context(), ddl)
	defer stmt.Free()
	built := mustBuildPlan(t, tableDumpBindContext{CompilerContext: compiler, ctx: compiler.GetContext(), increment: 4}, stmt)
	def := built.GetDdl().GetCreateTable().GetTableDef()
	require.NotEmpty(t, def.Checks)

	var find func(e *plan.Expr, fid int32) *plan.Expr
	find = func(e *plan.Expr, fid int32) *plan.Expr {
		if f := e.GetF(); f != nil {
			got, _ := function.DecodeOverloadID(f.Func.Obj)
			if got == fid {
				return e
			}
			for _, arg := range f.Args {
				if hit := find(arg, fid); hit != nil {
					return hit
				}
			}
		}
		return nil
	}
	timeNode := find(def.Checks[0].Check, function.TIME)
	dateNode := find(def.Checks[0].Check, function.DATE)
	require.NotNil(t, timeNode)
	require.NotNil(t, dateNode)
	_, timeOid := function.DecodeOverloadID(timeNode.GetF().Func.Obj)
	_, dateOid := function.DecodeOverloadID(dateNode.GetF().Func.Obj)
	t.Logf("current binding: time oid=%d notnull=%v, date oid=%d notnull=%v",
		timeOid, timeNode.Typ.NotNullable, dateOid, dateNode.Typ.NotNullable)
	// Current binding: both string conversions infer the row-local NULL
	// synthesis contract.
	require.False(t, timeNode.Typ.NotNullable)
	require.False(t, dateNode.Typ.NotNullable)
	mustAnalyzeDumpBindings(t, compiler, def, def)

	// The post-8dd published tree kept the TIME node NOT NULL while the
	// DATE conversion was already nullable.
	stored := proto.Clone(def).(*plan.TableDef)
	find(stored.Checks[0].Check, function.TIME).GetF().Func.Obj = function.EncodeOverloadID(function.TIME, 5)
	find(stored.Checks[0].Check, function.TIME).Typ.NotNullable = true
	mustAnalyzeDumpBindings(t, compiler, stored, stored)

	// The pre-8dd published tree kept both nodes NOT NULL.
	oldest := proto.Clone(def).(*plan.TableDef)
	find(oldest.Checks[0].Check, function.TIME).GetF().Func.Obj = function.EncodeOverloadID(function.TIME, 5)
	find(oldest.Checks[0].Check, function.TIME).Typ.NotNullable = true
	find(oldest.Checks[0].Check, function.DATE).Typ.NotNullable = true
	mustAnalyzeDumpBindings(t, compiler, oldest, oldest)

	// Forged mixed metadata stays rejected: a stored argument nullability
	// that no binding era ever produced.
	forged := proto.Clone(stored).(*plan.TableDef)
	forgedArg := find(forged.Checks[0].Check, function.TIME).GetF().Args[0]
	forgedArg.Typ.NotNullable = !forgedArg.Typ.NotNullable
	_, err := AnalyzeTableDumpBindings(compiler, forged, forged)
	require.ErrorContains(t, err, "table dump cannot verify bound")
}
