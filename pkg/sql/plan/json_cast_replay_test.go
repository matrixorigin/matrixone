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
	"encoding/hex"
	"encoding/json"
	"testing"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func schemaJSONCastCalls(t *testing.T, expr *Expr) []*Expr {
	t.Helper()
	var calls []*Expr
	require.NoError(t, visitPlanExprTree(expr, func(node *Expr) error {
		id, _ := function.DecodeOverloadID(node.GetF().GetFunc().GetObj())
		if id == function.CAST && node.Typ.Id == int32(types.T_json) {
			calls = append(calls, node)
		}
		return nil
	}))
	return calls
}

func requireSchemaJSONCastSlots(t *testing.T, expr *Expr, want ...int32) {
	t.Helper()
	calls := schemaJSONCastCalls(t, expr)
	require.Len(t, calls, len(want))
	for i, call := range calls {
		_, slot := function.DecodeOverloadID(call.GetF().GetFunc().GetObj())
		require.Equal(t, want[i], slot)
	}
}

// Both v4.2.9 and the pre-fix base bound explicit JSON CAST and CONVERT to
// overload 0. Reproduce that stored function ID independently of the replay
// binder, retaining the rest of the executable expression.
func storeReleasedJSONCast(t *testing.T, expr *Expr) {
	t.Helper()
	replaced := 0
	for _, call := range schemaJSONCastCalls(t, expr) {
		_, slot := function.DecodeOverloadID(call.GetF().Func.Obj)
		if slot == 1 {
			call.GetF().Func.Obj = function.EncodeOverloadID(function.CAST, 0)
			replaced++
		}
	}
	require.Equal(t, 1, replaced)
}

func TestReleasedJSONCastGeneratedReplay(t *testing.T) {
	for _, tc := range []struct{ name, cast string }{
		{"cast", "cast(`a b` as json)"},
		{"convert", "convert(`a b`, json)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			mock := NewMockOptimizer(false)
			// The generated JSON column also requires an implicit assignment
			// cast, exercising the fresh plan containing both overloads.
			sql := "create table p_json (id int primary key, `a b` varchar(16), " +
				"g json as (concat('[', json_length(" + tc.cast + "), ']')) stored) " +
				"partition by hash(id) partitions 2"
			built, err := runOneStmt(mock, t, sql)
			require.NoError(t, err)
			source := built.GetDdl().GetCreateTable().GetTableDef()
			source.Createsql = sql
			source.TableType = catalog.SystemOrdinaryRel
			gen := FindColumn(source.Cols, "g").GeneratedCol
			requireSchemaJSONCastSlots(t, gen.Expr, 0, 1)

			stmt, err := mysql.ParseOne(ctx, sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			create := stmt.(*tree.CreateTable)
			decl := extractGeneratedAttr(create.Defs[2].(*tree.ColumnTableDef))
			require.NoError(t, ValidatePartitionGeneratedDeclarations(ctx, source, create))
			gen = FindColumn(source.Cols, "g").GeneratedCol

			// Released generated origins omitted identifier quotes. Recovery
			// must prove the saved executable tree before repairing the text.
			storeReleasedJSONCast(t, gen.Expr)
			requireSchemaJSONCastSlots(t, gen.Expr, 0, 0)
			gen.OriginString = generatedExprSQL(decl.Expr)
			require.NotContains(t, gen.OriginString, "`")
			legacyOrigin := gen.OriginString
			savedExpr := DeepCopyExpr(gen.Expr)

			recovered, err := GeneratedOriginsForSchemaHash(ctx, source, false)
			require.NoError(t, err)
			recoveredGen := FindColumn(recovered.Cols, "g").GeneratedCol
			require.Contains(t, recoveredGen.OriginString, "`a b`")
			require.True(t, proto.Equal(savedExpr, recoveredGen.Expr))
			require.Equal(t, legacyOrigin, gen.OriginString)

			legacyHash, err := GeneratedOriginsForSchemaHash(ctx, recovered, true)
			require.NoError(t, err)
			require.Equal(t, legacyOrigin, FindColumn(legacyHash.Cols, "g").GeneratedCol.OriginString)

			require.NoError(t, ValidatePartitionGeneratedDeclarations(ctx, recovered, create))
			create.InheritedGenerated = tree.InheritedGenerated(recovered)
			create.PartitionOption.PartBy.Num = 4
			replayed, err := BuildPlan(mock.CurrentContext(), create, false)
			require.NoError(t, err)
			replayedGen := FindColumn(replayed.GetDdl().GetCreateTable().GetTableDef().Cols, "g").GeneratedCol
			require.True(t, proto.Equal(savedExpr, replayedGen.Expr))
		})
	}
}

func TestAlterModifyPreservesSchemaJSONCastOverloads(t *testing.T) {
	for _, tc := range []struct {
		name string
		slot int32
	}{
		{"released", 0},
		{"fresh", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			const sql = "create table source_t (id int primary key, s int, c int, " +
				"g json as (concat('[', json_length(cast(s as json)), ']')) stored, " +
				"constraint keep_rule check (json_length(convert(c, json)) >= 0))"
			built, err := runOneStmt(mock, t, sql)
			require.NoError(t, err)
			source := built.GetDdl().GetCreateTable().GetTableDef()
			source.Createsql = sql
			source.TableType = catalog.SystemOrdinaryRel
			source.TblId = 817
			for i, col := range source.Cols {
				col.ColId = uint64(i + 1)
			}
			gen := FindColumn(source.Cols, "g").GeneratedCol
			check := source.Checks[0]
			requireSchemaJSONCastSlots(t, gen.Expr, 0, 1)
			requireSchemaJSONCastSlots(t, check.Check, 1)
			if tc.slot == 0 {
				storeReleasedJSONCast(t, gen.Expr)
				storeReleasedJSONCast(t, check.Check)
			}
			genBefore, checkBefore := DeepCopyExpr(gen.Expr), DeepCopyExpr(check.Check)
			mock.ctxt.tables[source.Name] = source
			mock.ctxt.objects[source.Name] = &ObjectRef{SchemaName: "tpch", ObjName: source.Name, Obj: int64(source.TblId)}

			// CHANGE supports retyping a generated column's input while
			// MODIFY supports retyping a CHECK-only input.
			alterPlan, err := runOneStmt(mock, t,
				"alter table source_t algorithm=copy, change column s s bigint, modify column c bigint")
			require.NoError(t, err)
			alter := alterPlan.GetDdl().GetAlterTable()
			target := alter.CopyTableDef
			require.EqualValues(t, types.T_int64, FindColumn(target.Cols, "s").Typ.Id)
			require.EqualValues(t, types.T_int64, FindColumn(target.Cols, "c").Typ.Id)
			targetGen := FindColumn(target.Cols, "g").GeneratedCol
			requireSchemaJSONCastSlots(t, targetGen.Expr, 0, tc.slot)
			requireSchemaJSONCastSlots(t, target.Checks[0].Check, tc.slot)
			for _, bound := range []*Expr{targetGen.Expr, target.Checks[0].Check} {
				calls := schemaJSONCastCalls(t, bound)
				operand := calls[len(calls)-1].GetF().Args[0]
				require.NotNil(t, operand.GetCol())
				require.EqualValues(t, types.T_int64, operand.Typ.Id)
			}

			// Reopen the replacement CREATE with the final inherited catalog
			// expressions, as the ALTER COPY executor does.
			stmt, err := mysql.ParseOne(t.Context(), alter.CreateTmpTableSql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			create := stmt.(*tree.CreateTable)
			create.InheritedGenerated = tree.InheritedGeneratedForReplay(target)
			create.InheritedChecks = tree.InheritedChecks(target)
			reopened, err := BuildPlan(mock.CurrentContext(), create, false)
			require.NoError(t, err)
			table := reopened.GetDdl().GetCreateTable().GetTableDef()
			require.True(t, proto.Equal(targetGen.Expr, FindColumn(table.Cols, "g").GeneratedCol.Expr))
			require.True(t, proto.Equal(target.Checks[0].Check, table.Checks[0].Check))
			require.True(t, proto.Equal(genBefore, gen.Expr))
			require.True(t, proto.Equal(checkBefore, check.Check))
		})
	}
}

func releasedJSONStringEquality(t *testing.T) []byte {
	t.Helper()
	// mo_columns.attr_generated from the v4.2.9 binary for (doc->'$.a') = '1'.
	// The released comparison casts JSON to VARCHAR and keeps the text literal.
	data, err := hex.DecodeString("0a7b0a02080a3a750a0342013d125f0a06083d20ffff033a550a0d2080808080d00242046361737412380a02083e3a320a152080808080c01f420c6a736f6e5f6578747261637412080a02083e2a021001120f0a06083d1001200312055a03242e61120a0a06083d20ffff035a00120d0a06083d1001200112035a0131122228286a736f6e5f6578747261637428646f632c2027242e61272929203d20273127291801")
	require.NoError(t, err)
	return data
}

func TestReleasedJSONStringEqualityDeclaration(t *testing.T) {
	ctx := t.Context()
	const sql = "create table jh (id int primary key, doc json, g bool as ((doc->'$.a') = '1') stored) partition by hash(id) partitions 2"
	source, err := buildTestCreateTableStmt(NewMockOptimizer(false), sql)
	require.NoError(t, err)
	stmt, err := mysql.ParseOne(ctx, sql, 1)
	require.NoError(t, err)
	defer stmt.Free()
	create := stmt.(*tree.CreateTable)

	for _, released := range []bool{false, true} {
		table := DeepCopyTableDef(source, true)
		gen := FindColumn(table.Cols, "g").GeneratedCol
		if released {
			gen.Reset()
			require.NoError(t, gen.Unmarshal(releasedJSONStringEquality(t)))
			require.NotNil(t, catalogImplicitCast(gen.Expr.GetF().Args[0]))
		} else {
			require.Equal(t, function.JSONStringScalarName, gen.Expr.GetF().Args[1].GetF().GetFunc().GetObjName())
		}
		saved := DeepCopyExpr(gen.Expr)
		require.NoError(t, ValidatePartitionGeneratedDeclarations(ctx, table, create))
		require.True(t, proto.Equal(saved, FindColumn(table.Cols, "g").GeneratedCol.Expr))

		// Keep the declaration text intact. A different literal or operator
		// in the executable tree must still fail the binding proof.
		bad := DeepCopyTableDef(table, true)
		lit := FindColumn(bad.Cols, "g").GeneratedCol.Expr.GetF().Args[1]
		if !released {
			lit = lit.GetF().Args[0]
		}
		require.Equal(t, "1", lit.GetLit().GetSval())
		lit.GetLit().Value = makePlan2StringConstExprWithType("2").GetLit().Value
		require.ErrorContains(t, ValidatePartitionGeneratedDeclarations(ctx, bad, create), "cannot prove the saved declaration")
		bad = DeepCopyTableDef(table, true)
		FindColumn(bad.Cols, "g").GeneratedCol.Expr.GetF().Func.Obj = function.EncodeOverloadID(function.NOT_EQUAL, 0)
		require.ErrorContains(t, ValidatePartitionGeneratedDeclarations(ctx, bad, create), "cannot prove the saved declaration")
	}
}

func TestShowCreateJSONStringEquality(t *testing.T) {
	ctx := t.Context()
	const sql = "create table j (id int primary key, doc json, g bool as ((doc->'$.a') = '1') stored, " +
		"constraint c check (id < 0 or doc->'$.a' <> '2'))"
	for _, released := range []bool{false, true} {
		opt := NewMockOptimizer(false)
		table, err := buildTestCreateTableStmt(opt, sql)
		require.NoError(t, err)
		gen := FindColumn(table.Cols, "g").GeneratedCol
		check := table.Checks[0]
		if released {
			gen.Reset()
			require.NoError(t, gen.Unmarshal(releasedJSONStringEquality(t)))
			check.Check, err = bindCheckExpr(schemaExprRebindContext(ctx, gen.Expr), table, check.OriginSql, -1)
			require.NoError(t, err)
		}
		before := DeepCopyTableDef(table, true)
		ddl, stmt, err := constructShowCreateTableSQL(opt.CurrentContext(), table, nil)
		require.NoError(t, err)
		if stmt != nil {
			stmt.Free()
		}
		// Execute the emitted text alone, without inherited expressions.
		fresh, err := buildTestCreateTableStmt(NewMockOptimizer(false), ddl)
		require.NoError(t, err)
		require.True(t, generatedOriginExprEqual(ctx, gen.Expr, FindColumn(fresh.Cols, "g").GeneratedCol.Expr), ddl)
		require.True(t, generatedOriginExprEqual(ctx, check.Check, fresh.Checks[0].Check), ddl)
		require.True(t, proto.Equal(FindColumn(before.Cols, "g").GeneratedCol, gen))
		require.True(t, proto.Equal(before.Checks[0], check))
		if released {
			require.Contains(t, ddl, "as varchar(65535)")
			// Do not emit a declaration that disagrees with the saved literal.
			gen.OriginString = "json_extract(doc, '$.a') = '2'"
			_, _, err = constructShowCreateTableSQL(opt.CurrentContext(), table, nil)
			require.ErrorContains(t, err, "cannot preserve JSON comparison")
		} else {
			require.NotContains(t, ddl, "cast(")
		}
	}
}

func TestShowCreateLoweredJSONComparisons(t *testing.T) {
	ctx := t.Context()
	opt := NewMockOptimizer(false)
	table, err := buildTestCreateTableStmt(opt, "create table j (id int primary key, doc json, s varchar(64), g bool as (id > 0) virtual, constraint c check (id > 0))")
	require.NoError(t, err)
	col := FindColumn(table.Cols, "g")
	legacy := context.WithValue(ctx, legacyJSONStringEqualityKey{}, true)
	for _, expr := range []string{
		"doc->'$.a' in ('1', '2', '3')",
		"doc->'$.a' not in ('1')",
		"doc->'$.a' in (1, '1')",
		"id in (1, 2, if(doc->'$.a'='1', 3, 4))",
		"id not in (1, 2, if(doc->'$.a'='1', 3, 4))",
		"s in ('a', 'b', if(doc->'$.a'='1', 'c', 'd'))",
		"(id,doc->'$.a') = (2,'1')",
		"(doc->'$.a',id) <> ('1',10)",
		"(doc->'$.a',id) <=> ('1',10)",
		"(doc->'$.a' in ('1','2'),id) = (true,1)",
		"(nullif(doc->'$.a','1'),id) = (doc->'$.b',1)",
		"(doc->'$.a' in ('1','2'),id) in ((true,1),(false,2))",
		"(if(doc->'$.a'='1',1,0),id) < (1,10)",
		"(1,id) <= (doc->'$.a'='1',10)",
		"(id,doc->'$.a'='1',id+1) > (0,true,if(doc->'$.b'='2',10,20))",
		"(id,10) >= (0,if(doc->'$.a'='1',1,0))",
		"(if(doc->'$.a'='1',1,0),id) between (1,0) and (1,10)",
		"(if(doc->'$.a'='1',1,0),id) not between (1,0) and (1,10)",
		"(if(doc->'$.a'='1',1,0),id) between (if(doc->'$.b'='2',0,1),0) and (1,if(doc->'$.c'='3',10,20))",
		"(doc->'$.a',id) not in (('1',1),('1',2))",
		"(doc->'$.a',id) in (('1',1),(doc->'$.b',2))",
		"nullif(doc->'$.a','1') is null",
		"nullif(nullif(doc->'$.a','0'),'1') is null",
		"doc->'$.a'='1' or cast(doc as char)='2'",
		"case when doc->'$.a'<=>'1' then true else false end",
		"case doc->'$.a' when doc->'$.b' then true when '1' then false end",
		"case doc->'$.a' when '1' then true when doc->'$.b' then false end",
		"case if(doc->'$.b'='2',doc->'$.a',doc->'$.c') when 1 then true when '1' then false else true end",
		"case nullif(doc->'$.a','0') when '1' then true when doc->'$.b' then false end",
		"case doc->'$.a' when '1' then true when '2' then false end",
		"doc->'$.a' = 0x31",
		"doc->'$.a' = 0b00110001",
		"doc->'$.a' in (0x31, 0b00110001, _binary '1')",
		"nullif(doc->'$.a', 0x31) is null",
		"case doc->'$.a' when _binary '1' then true when 0x31 then false when 0b00110001 then false else true end",
		"str_to_date(if(doc->'$.a'='1','2025-03-12','2026-04-30'),'%Y-%m-%d') is not null",
	} {
		t.Run(expr, func(t *testing.T) {
			for _, released := range []bool{true, false} {
				bindCtx := ctx
				if released {
					bindCtx = legacy
				}
				saved, err := bindGeneratedColumnOrigin(bindCtx, expr, col, table.Cols, false)
				require.NoError(t, err)
				col.GeneratedCol = saved
				chk, err := bindCheckExpr(bindCtx, table, expr, -1)
				require.NoError(t, err)
				table.Checks[0].OriginSql = expr
				table.Checks[0].Check = chk

				ddl, stmt, err := ConstructCreateTableSQL(opt.CurrentContext(), table, nil, false, nil)
				require.NoError(t, err)
				if stmt != nil {
					stmt.Free()
				}
				fresh, err := buildTestCreateTableStmt(NewMockOptimizer(false), ddl)
				require.NoError(t, err)
				require.True(t, generatedOriginExprEqual(ctx, saved.Expr, FindColumn(fresh.Cols, "g").GeneratedCol.Expr), "released=%v ddl=%s", released, ddl)
				require.True(t, generatedOriginExprEqual(ctx, chk, fresh.Checks[0].Check), "released=%v ddl=%s", released, ddl)
				if !released {
					require.NotContains(t, ddl, "as varchar(65535)", ddl)
				}
			}
		})
	}
}

func TestJSONStringEqualityViewBinding(t *testing.T) {
	opt := NewMockOptimizer(true)
	cc := opt.CurrentContext().(*MockCompilerContext)
	db := cc.DefaultDatabase()
	cc.objects["j"] = &ObjectRef{SchemaName: db, ObjName: "j"}
	cc.tables["j"] = &TableDef{Name: "j", DbName: db, TableType: catalog.SystemOrdinaryRel,
		Cols: []*ColDef{
			{Name: "doc", Typ: Type{Id: int32(types.T_json)}},
			{Name: "s", Typ: Type{Id: int32(types.T_varchar), Width: 10}},
		}}

	for _, legacy := range []bool{true, false} {
		const ddl = "create view v as select doc, s, doc = s as matched from j"
		ctx := &restoreViewMockCompilerContext{
			MockCompilerContext: cc,
			rootSQL:             ddl,
			mode:                ViewBindingMode{LegacyJSONStringEquality: legacy},
		}
		stmt, err := mysql.ParseOne(t.Context(), ddl, 1)
		require.NoError(t, err)
		built, err := BuildPlan(ctx, stmt, false)
		stmt.Free()
		require.NoError(t, err)
		view := built.GetDdl().GetCreateView().TableDef
		var data ViewData
		require.NoError(t, json.Unmarshal([]byte(view.ViewSql.View), &data))
		require.Equal(t, !legacy, data.JSONStringScalarEquality)
		view.DbName, view.TableType = db, catalog.SystemViewRel
		cc.objects["v"] = &ObjectRef{SchemaName: db, ObjName: "v"}
		cc.tables["v"] = view

		// The outer comparison must use the current rule even when v is old.
		q, err := runOneStmt(opt, t, "select matched, doc <> s from v")
		require.NoError(t, err)
		domains := make(map[int32]types.T)
		for _, node := range q.GetQuery().Nodes {
			for _, expr := range node.ProjectList {
				walkPlanExpr(expr, func(e *Expr) {
					fn := e.GetF()
					if fn == nil {
						return
					}
					id, _ := function.DecodeOverloadID(fn.GetFunc().GetObj())
					if id == function.EQUAL || id == function.NOT_EQUAL {
						domains[id] = types.T(fn.Args[0].Typ.Id)
					}
				})
			}
		}
		require.Equal(t, types.T_json, domains[function.NOT_EQUAL])
		if legacy {
			require.Equal(t, types.T_varchar, domains[function.EQUAL])
		} else {
			require.Equal(t, types.T_json, domains[function.EQUAL])
		}
	}
}

func TestJSONStringEqualityDefaultReplay(t *testing.T) {
	const sql = `create table d (
		id int primary key,
		flag bool default (json_extract('{"a":1}', '$.a') = '1'),
		n int default (case json_extract('{"a":1}', '$.a') when '1' then 7 else 8 end),
		r int default (if(json_extract('{"a":1}', '$.a') = '1', 11, 19) + floor(rand() * 2)),
		dyn bool default (cast(if(rand() >= 0, '1', '2') as json) = '1'),
		pin bool default (floor(rand() * 10) in (1, 2, if(cast(if(rand() >= 0, '1', '2') as json) = '1', 3, 4))),
		nn bool default (nullif(nullif(cast(if(rand() >= 0, '1', '2') as json), '0'), '1') is null),
		u json default (json_object('t', unix_timestamp(if(json_extract('{"a":1}', '$.a') = '1', '2025-03-12 22:00:00', '2026-04-30 11:00:00')))),
		e enum('yes','no') default (cast_value_to_index('yes,no', if(json_extract('{"a":1}', '$.a') = '1', 'yes', 'no')))
	)`
	ctx := t.Context()
	old := NewMockOptimizer(false)
	old.ctxt.GetProcess().Ctx = context.WithValue(ctx, legacyJSONStringEqualityKey{}, true)
	released, err := buildTestCreateTableStmt(old, sql)
	require.NoError(t, err)
	storeReleasedJSONCast(t, FindColumn(released.Cols, "dyn").Default.Expr)
	mock := NewMockOptimizer(false)
	fresh, err := buildTestCreateTableStmt(mock, sql)
	require.NoError(t, err)
	require.Equal(t, FindColumn(released.Cols, "flag").Default.OriginString,
		FindColumn(fresh.Cols, "flag").Default.OriginString)

	// Exercise the omitted-column path. RAND() is always non-negative,
	// so dyn has a predictable value while its comparison remains dynamic.
	omitted := func(table *TableDef) []string {
		t.Helper()
		var values []string
		for _, name := range []string{"flag", "n", "dyn", "e"} {
			expr, err := assignmentDefault(ctx, FindColumn(table.Cols, name), false)
			require.NoError(t, err)
			value, err := evalConstantExpr(t, expr)
			require.NoError(t, err)
			values = append(values, value)
		}
		return values
	}
	require.Equal(t, []string{"true", "7", "true", "1"}, omitted(released))
	require.Equal(t, []string{"false", "8", "false", "2"}, omitted(fresh))
	for _, source := range []*TableDef{released, fresh} {
		before := proto.Clone(source)
		for _, compiler := range []CompilerContext{&mock.ctxt, nil} {
			ddl, stmt, err := ConstructCreateTableSQL(compiler, source, nil, false, nil)
			require.NoError(t, err)
			if stmt != nil {
				stmt.Free()
			}
			rebuilt, err := buildTestCreateTableStmt(mock, ddl)
			require.NoError(t, err)
			require.Equal(t, omitted(source), omitted(rebuilt), ddl)
			for _, colName := range []string{"r", "pin", "nn", "u"} {
				rebuiltExpr := FindColumn(rebuilt.Cols, colName).Default.Expr
				require.NotNil(t, rebuiltExpr.GetF(), colName)
				require.True(t, generatedOriginExprEqual(ctx, FindColumn(source.Cols, colName).Default.Expr, rebuiltExpr), "col=%s ddl=%s", colName, ddl)
			}
		}
		require.True(t, proto.Equal(before, source))
	}

	FindColumn(released.Cols, "n").Default.OriginString = "(case json_extract('1', '$') when '1' then 9 else 10 end)"
	_, _, err = constructShowCreateTableSQL(&mock.ctxt, released, nil)
	require.ErrorContains(t, err, "cannot preserve JSON comparison")
}

func TestJSONStringEqualityDefaultTimeZone(t *testing.T) {
	const sql = `create table t (
		v timestamp(6) default (if(json_extract('{"a":1}', '$.a') = '1',
			'2025-03-12 22:00:00.123456', '2026-04-30 11:00:00.654321')),
		w varchar(64) default (concat(from_unixtime(if(json_extract('{"a":1}', '$.a') = '1',
			1741788000, 1777518000), '%Y-%m-%d %H:%i:%s'), rand()))
	)`
	for _, tc := range []struct {
		legacy  bool
		wantUTC string
	}{
		{true, "2025-03-12 14:00:00.123456"},
		{false, "2026-04-30 03:00:00.654321"},
	} {
		writer := NewMockOptimizer(false)
		proc := writer.ctxt.GetProcess()
		if tc.legacy {
			proc.Ctx = context.WithValue(proc.Ctx, legacyJSONStringEqualityKey{}, true)
		}
		proc.GetSessionInfo().TimeZone = time.FixedZone("writer", 8*3600)
		source, err := buildTestCreateTableStmt(writer, sql)
		require.NoError(t, err)
		saved := FindColumn(source.Cols, "v").Default.Expr
		require.NotNil(t, saved.GetLit())
		require.Equal(t, tc.wantUTC, types.Timestamp(saved.GetLit().GetTimestampval()).String2(time.UTC, 6))
		reader := NewMockOptimizer(false)
		reader.ctxt.GetProcess().GetSessionInfo().TimeZone = time.UTC
		for _, compiler := range []CompilerContext{&reader.ctxt, nil} {
			ddl, stmt, err := ConstructCreateTableSQL(compiler, source, nil, false, nil)
			require.NoError(t, err)
			if stmt != nil {
				stmt.Free()
			}
			target := reader
			if compiler == nil {
				target = NewMockOptimizer(false)
				target.ctxt.GetProcess().GetSessionInfo().TimeZone = time.FixedZone("subscriber", -6*3600)
			}
			rebuilt, err := buildTestCreateTableStmt(target, ddl)
			require.NoError(t, err)
			require.True(t, generatedOriginExprEqual(t.Context(), saved, FindColumn(rebuilt.Cols, "v").Default.Expr), ddl)
			dynamic := FindColumn(source.Cols, "w").Default.Expr
			require.NotNil(t, dynamic.GetF())
			require.True(t, generatedOriginExprEqual(t.Context(), dynamic, FindColumn(rebuilt.Cols, "w").Default.Expr), ddl)
		}
	}
}

func TestShowCreateTupleBetweenJSONEqualitySemantics(t *testing.T) {
	ctx := t.Context()
	const sql = `create table tb (
		pk int primary key,
		doc json,
		id int,
		g_between bool as ((if(doc->'$.a' = '1', 1, 0), id) between (1, 0) and (1, 10)) stored,
		g_not_between bool as ((if(doc->'$.a' = '1', 1, 0), id) not between (1, 0) and (1, 10)) stored
	)`

	freshOpt := NewMockOptimizer(false)
	fresh, err := buildTestCreateTableStmt(freshOpt, sql)
	require.NoError(t, err)

	legacy := context.WithValue(ctx, legacyJSONStringEqualityKey{}, true)
	released := DeepCopyTableDef(fresh, true)
	for _, colName := range []string{"g_between", "g_not_between"} {
		col := FindColumn(released.Cols, colName)
		col.GeneratedCol, err = bindGeneratedColumnOrigin(legacy, col.GeneratedCol.OriginString, col, released.Cols, col.GeneratedCol.IsStored)
		require.NoError(t, err)
		_, isLegacy := schemaExprBindings(ctx, col.GeneratedCol.Expr)
		require.True(t, isLegacy, "expected released legacy binding for %s", colName)
		_, isFreshLegacy := schemaExprBindings(ctx, FindColumn(fresh.Cols, colName).GeneratedCol.Expr)
		require.False(t, isFreshLegacy, "expected fresh binding for %s", colName)
	}

	releasedDDL, stmt, err := ConstructCreateTableSQL(freshOpt.CurrentContext(), released, nil, false, nil)
	require.NoError(t, err)
	if stmt != nil {
		stmt.Free()
	}
	require.Contains(t, releasedDDL, "between")
	require.Contains(t, releasedDDL, "not between")
	require.Contains(t, releasedDDL, "as varchar(65535)")
	recreated, err := buildTestCreateTableStmt(NewMockOptimizer(false), releasedDDL)
	require.NoError(t, err)

	freshDDL, stmt, err := ConstructCreateTableSQL(freshOpt.CurrentContext(), fresh, nil, false, nil)
	require.NoError(t, err)
	if stmt != nil {
		stmt.Free()
	}
	require.NotContains(t, freshDDL, "as varchar(65535)")

	evalRows := func(table *TableDef, colName string) []string {
		t.Helper()
		proc := testutil.NewProc(t)
		defer proc.Free()
		docStrings := []string{`{"a":1}`, `{"a":1}`, `{"a":1}`, `{"a":"1"}`}
		docBytes := make([]string, len(docStrings))
		for i, s := range docStrings {
			bj, err := types.ParseStringToByteJson(s)
			require.NoError(t, err)
			raw, err := bj.Marshal()
			require.NoError(t, err)
			docBytes[i] = string(raw)
		}
		bat := batch.NewWithSize(3)
		bat.SetRowCount(len(docStrings))
		bat.Vecs[0] = testutil.MakeInt32Vector([]int32{1, 2, 3, 4}, nil, proc.Mp())
		bat.Vecs[1] = testutil.MakeTextVector(docBytes, nil, proc.Mp())
		bat.Vecs[1].SetType(types.T_json.ToType())
		bat.Vecs[2] = testutil.MakeInt32Vector([]int32{9, 0, 11, 9}, []uint64{1}, proc.Mp())
		defer bat.Clean(proc.Mp())

		exec, err := colexec.NewExpressionExecutor(proc, FindColumn(table.Cols, colName).GeneratedCol.Expr)
		require.NoError(t, err)
		defer exec.Free()
		vec, err := exec.Eval(proc, []*batch.Batch{bat}, nil)
		require.NoError(t, err)
		out := make([]string, len(docStrings))
		for i := range docStrings {
			if vec.IsNull(uint64(i)) {
				out[i] = "NULL"
			} else {
				out[i] = vec.RowToString(i)
			}
		}
		return out
	}

	// Rows: ({"a":1}, 9), ({"a":1}, NULL), ({"a":1}, 11), ({"a":"1"}, 9)
	require.Equal(t, []string{"true", "NULL", "false", "true"}, evalRows(released, "g_between"))
	require.Equal(t, []string{"true", "NULL", "false", "true"}, evalRows(recreated, "g_between"))
	require.Equal(t, []string{"false", "false", "false", "true"}, evalRows(fresh, "g_between"))

	require.Equal(t, []string{"false", "NULL", "true", "false"}, evalRows(released, "g_not_between"))
	require.Equal(t, []string{"false", "NULL", "true", "false"}, evalRows(recreated, "g_not_between"))
	require.Equal(t, []string{"true", "true", "true", "false"}, evalRows(fresh, "g_not_between"))
}

func TestShowCreateHexBitLiteralJSONEqualitySemantics(t *testing.T) {
	ctx := t.Context()
	const sql = `create table th (
		pk int primary key,
		doc json,
		g_hex bool as (json_extract(doc, '$.a') = 0x31) stored,
		g_bit bool as (json_extract(doc, '$.a') = 0b00110001) stored,
		g_bin bool as (json_extract(doc, '$.a') = _binary '1') stored,
		g_bin_hex bool as (json_extract(doc, '$.a') = _binary 0x31) stored,
		v_hex varchar(10) default (if(json_extract('{"a":1}', '$.a') = 0x31, 'yes', 'no')),
		v_bit varchar(10) default (if(json_extract('{"a":1}', '$.a') = 0b00110001, 'yes', 'no'))
	)`

	freshOpt := NewMockOptimizer(false)
	fresh, err := buildTestCreateTableStmt(freshOpt, sql)
	require.NoError(t, err)

	legacy := context.WithValue(ctx, legacyJSONStringEqualityKey{}, true)
	oldOpt := NewMockOptimizer(false)
	oldOpt.ctxt.GetProcess().Ctx = legacy
	released, err := buildTestCreateTableStmt(oldOpt, sql)
	require.NoError(t, err)
	for _, colName := range []string{"g_hex", "g_bit", "g_bin", "g_bin_hex"} {
		col := FindColumn(released.Cols, colName)
		col.GeneratedCol, err = bindGeneratedColumnOrigin(legacy, col.GeneratedCol.OriginString, col, released.Cols, col.GeneratedCol.IsStored)
		require.NoError(t, err)
	}
	for _, colName := range []string{"g_hex", "g_bit"} {
		_, isLegacy := schemaExprBindings(ctx, FindColumn(released.Cols, colName).GeneratedCol.Expr)
		require.True(t, isLegacy, "expected released VARCHAR cast for %s", colName)
		_, isFreshLegacy := schemaExprBindings(ctx, FindColumn(fresh.Cols, colName).GeneratedCol.Expr)
		require.False(t, isFreshLegacy, "expected fresh JSON string scalar for %s", colName)
	}
	for _, colName := range []string{"g_bin", "g_bin_hex"} {
		_, isLegacy := schemaExprBindings(ctx, FindColumn(released.Cols, colName).GeneratedCol.Expr)
		require.False(t, isLegacy, "_binary literal %s must stay distinct from VARCHAR cast", colName)
	}

	releasedDDL, stmt, err := ConstructCreateTableSQL(freshOpt.CurrentContext(), released, nil, false, nil)
	require.NoError(t, err)
	if stmt != nil {
		stmt.Free()
	}
	recreated, err := buildTestCreateTableStmt(NewMockOptimizer(false), releasedDDL)
	require.NoError(t, err, releasedDDL)

	freshDDL, stmt, err := ConstructCreateTableSQL(freshOpt.CurrentContext(), fresh, nil, false, nil)
	require.NoError(t, err)
	if stmt != nil {
		stmt.Free()
	}
	require.NotContains(t, freshDDL, "as varchar(65535)", freshDDL)

	// Verify DEFAULT expressions on VARCHAR columns (0x31 and 0b00110001).
	for _, colName := range []string{"v_hex", "v_bit"} {
		relVal, err := evalConstantExpr(t, FindColumn(released.Cols, colName).Default.Expr)
		require.NoError(t, err)
		recVal, err := evalConstantExpr(t, FindColumn(recreated.Cols, colName).Default.Expr)
		require.NoError(t, err)
		freshVal, err := evalConstantExpr(t, FindColumn(fresh.Cols, colName).Default.Expr)
		require.NoError(t, err)
		require.Equal(t, "yes", relVal, colName)
		require.Equal(t, "yes", recVal, colName)
		require.Equal(t, "no", freshVal, colName)
	}

	// Rows: numeric {"a":1}, string {"a":"1"}, SQL NULL
	evalRows := func(table *TableDef, colName string) []string {
		t.Helper()
		proc := testutil.NewProc(t)
		defer proc.Free()
		docStrings := []string{`{"a":1}`, `{"a":"1"}`, `{"a":1}`}
		docBytes := make([]string, len(docStrings))
		for i, s := range docStrings {
			bj, err := types.ParseStringToByteJson(s)
			require.NoError(t, err)
			raw, err := bj.Marshal()
			require.NoError(t, err)
			docBytes[i] = string(raw)
		}
		bat := batch.NewWithSize(2)
		bat.SetRowCount(len(docStrings))
		bat.Vecs[0] = testutil.MakeInt32Vector([]int32{1, 2, 3}, nil, proc.Mp())
		bat.Vecs[1] = testutil.MakeTextVector(docBytes, []uint64{2}, proc.Mp())
		bat.Vecs[1].SetType(types.T_json.ToType())
		defer bat.Clean(proc.Mp())

		exec, err := colexec.NewExpressionExecutor(proc, FindColumn(table.Cols, colName).GeneratedCol.Expr)
		require.NoError(t, err)
		defer exec.Free()
		vec, err := exec.Eval(proc, []*batch.Batch{bat}, nil)
		require.NoError(t, err)
		out := make([]string, len(docStrings))
		for i := range docStrings {
			if vec.IsNull(uint64(i)) {
				out[i] = "NULL"
			} else {
				out[i] = vec.RowToString(i)
			}
		}
		return out
	}

	for _, colName := range []string{"g_hex", "g_bit"} {
		require.Equal(t, []string{"true", "true", "NULL"}, evalRows(released, colName), colName)
		require.Equal(t, []string{"true", "true", "NULL"}, evalRows(recreated, colName), colName)
		require.Equal(t, []string{"false", "true", "NULL"}, evalRows(fresh, colName), colName)
	}
	for _, colName := range []string{"g_bin", "g_bin_hex"} {
		// _binary literals bind through T_varbinary -> T_json identically in released and fresh.
		require.True(t, generatedOriginExprEqual(ctx, FindColumn(released.Cols, colName).GeneratedCol.Expr, FindColumn(fresh.Cols, colName).GeneratedCol.Expr), colName)
		require.True(t, generatedOriginExprEqual(ctx, FindColumn(released.Cols, colName).GeneratedCol.Expr, FindColumn(recreated.Cols, colName).GeneratedCol.Expr), colName)
		want := evalRows(fresh, colName)
		require.Equal(t, []string{"false", "false", "NULL"}, want, colName)
		require.Equal(t, want, evalRows(released, colName), colName)
		require.Equal(t, want, evalRows(recreated, colName), colName)
	}
}
