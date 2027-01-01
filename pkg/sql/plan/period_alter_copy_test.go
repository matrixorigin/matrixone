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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func periodCall(t *testing.T, expr *planpb.Expr, fid int32) *planpb.Function {
	t.Helper()
	var found *planpb.Function
	err := visitExecutablePlanExprTree(expr, func(node *planpb.Expr) error {
		if f := node.GetF(); f != nil && f.Func != nil {
			got, _ := function.DecodeOverloadID(f.Func.Obj)
			if got == fid {
				found = f
			}
		}
		return nil
	})
	require.NoError(t, err)
	require.NotNil(t, found)
	return found
}

func TestAlterCopyPreservesPeriodOverloadFamily(t *testing.T) {
	for _, tc := range []struct {
		name   string
		legacy bool
		clause string
		slot   int32
	}{
		{"legacy signed widening", true, "modify p bigint", 0},
		{"current unsigned conversion", false, "modify p bigint unsigned", 7},
		{"current floating conversion", false, "modify p double", 7},
		{"legacy retained expression", true, "add column n int", 0},
		{"current signed widening", false, "modify p bigint", 7},
		{"current retained expression", false, "add column n int", 7},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := newCheckAlterOptimizer(t, "create table check_t(id int primary key, p int, g bigint as (period_add(p, 1)) stored, constraint chk_period check (period_diff(p, 200001) is not null))")
			source := mock.ctxt.tables["check_t"]
			source.Name2ColIndex = make(map[string]int32, len(source.Cols))
			for i, col := range source.Cols {
				col.ColId = uint64(i + 1)
				source.Name2ColIndex[col.Name] = int32(i)
			}
			require.Len(t, source.Checks, 1)
			check := periodCall(t, source.Checks[0].Check, function.PERIOD_DIFF)
			gen := periodCall(t, FindColumn(source.Cols, "g").GeneratedCol.Expr, function.PERIOD_ADD)
			if tc.legacy {
				check.Func.Obj = function.EncodeOverloadID(function.PERIOD_DIFF, 0)
				gen.Func.Obj = function.EncodeOverloadID(function.PERIOD_ADD, 0)
			}

			p := mustPlan(t, mock, "alter table check_t algorithm=copy, "+tc.clause)
			alter := p.GetDdl().GetAlterTable()
			require.Equal(t, planpb.AlterTable_COPY, alter.AlgorithmType)
			parent, err := WithAlterTableDDLReplay(t.Context(), mock.ctxt.DefaultDatabase(), alter.TableDef, alter.CopyTableDef)
			require.NoError(t, err)
			mock.ctxt.SetContext(parent)
			rebuilt := mustPlan(t, mock, alter.CreateTmpTableSql).GetDdl().GetCreateTable().TableDef
			require.Len(t, rebuilt.Checks, 1)
			require.Equal(t, function.EncodeOverloadID(function.PERIOD_DIFF, tc.slot), periodCall(t, rebuilt.Checks[0].Check, function.PERIOD_DIFF).Func.Obj)
			require.Equal(t, function.EncodeOverloadID(function.PERIOD_ADD, tc.slot), periodCall(t, FindColumn(rebuilt.Cols, "g").GeneratedCol.Expr, function.PERIOD_ADD).Func.Obj)
			require.True(t, mustAnalyzeDumpBindings(t, &mock.ctxt, rebuilt, rebuilt))
		})
	}
	t.Run("changed default cannot silently reauthor retained period", func(t *testing.T) {
		mock := newCheckAlterOptimizer(t, "create table check_t(id int primary key, p int default 200001, g bigint as (period_diff(p, default(p))) stored)")
		source := mock.ctxt.tables["check_t"]
		source.Name2ColIndex = make(map[string]int32, len(source.Cols))
		for i, col := range source.Cols {
			col.ColId = uint64(i + 1)
			source.Name2ColIndex[col.Name] = int32(i)
		}
		periodCall(t, FindColumn(source.Cols, "g").GeneratedCol.Expr, function.PERIOD_DIFF).Func.Obj = function.EncodeOverloadID(function.PERIOD_DIFF, 0)
		_, err := runOneStmt(mock, t, "alter table check_t alter p set default 200002, algorithm=copy")
		require.ErrorContains(t, err, "stored PERIOD overload")
	})
}

// Start from the real main binder and change only the slot that distinguished
// pre-change main for these nullable inputs. Assign catalog IDs before ALTER.
func periodCopySource(t *testing.T, ddl string, legacy bool) *MockOptimizer {
	t.Helper()
	mock := newCheckAlterOptimizer(t, ddl)
	source := mock.ctxt.tables["check_t"]
	source.Name2ColIndex = make(map[string]int32, len(source.Cols))
	for i, col := range source.Cols {
		col.ColId = uint64(i + 1)
		source.Name2ColIndex[col.Name] = int32(i)
	}
	if legacy {
		for _, item := range tableDumpExpressions(source) {
			require.NoError(t, planpb.VisitExprTree(item.expr, func(e *planpb.Expr) error {
				if f := e.GetF(); f != nil && function.IsPeriodOverload(f.Func.GetObj()) {
					fid, _ := function.DecodeOverloadID(f.Func.Obj)
					f.Func.Obj = function.EncodeOverloadID(fid, 0)
				}
				return nil
			}))
		}
	}
	return mock
}

func rebuildPeriodCopy(t *testing.T, mock *MockOptimizer, clause string) *planpb.TableDef {
	t.Helper()
	alter := mustPlan(t, mock, "alter table check_t algorithm=copy, "+clause).GetDdl().GetAlterTable()
	require.Equal(t, planpb.AlterTable_COPY, alter.AlgorithmType)
	ctx, err := WithAlterTableDDLReplay(t.Context(), mock.ctxt.DefaultDatabase(), alter.TableDef, alter.CopyTableDef)
	require.NoError(t, err)
	previous := mock.ctxt.GetContext()
	mock.ctxt.SetContext(ctx)
	defer mock.ctxt.SetContext(previous)
	dst := mustPlan(t, mock, alter.CreateTmpTableSql).GetDdl().GetCreateTable().TableDef
	mock.ctxt.SetContext(previous)
	catalogScope := DeepCopyTableDef(dst, true)
	for _, col := range catalogScope.Cols {
		col.Typ.NotNullable = col.Default != nil && !col.Default.NullAbility
	}
	require.True(t, mustAnalyzeDumpBindings(t, &mock.ctxt, catalogScope, catalogScope))
	return dst
}

func TestPeriodR2CopyDefaultIdentity(t *testing.T) {
	const ddl = "create table check_t(id int primary key, p bigint, d bigint default 1, g bigint as (period_add(p,default(d))) stored)"
	for _, tc := range []struct {
		clause, name string
		slot         int32
	}{
		{"rename column g to g2", "g2", 0},
		{"change g g2 bigint as (period_add(p,default(d))) stored", "g2", 0},
		{"drop column g, add column g bigint as (period_add(p,default(d))) stored", "g", 7},
		{"change g g2 bigint as (period_add(p,default(d)+1)) stored", "g2", 7},
	} {
		t.Run(tc.clause, func(t *testing.T) {
			mock := periodCopySource(t, ddl, true)
			dst := rebuildPeriodCopy(t, mock, tc.clause)
			call := periodCall(t, FindColumn(dst.Cols, tc.name).GeneratedCol.Expr, function.PERIOD_ADD)
			require.Equal(t, function.EncodeOverloadID(function.PERIOD_ADD, tc.slot), call.Func.Obj)
		})
	}
	t.Run("rename and change referenced default", func(t *testing.T) {
		mock := periodCopySource(t, ddl, true)
		_, err := runOneStmt(mock, t, "alter table check_t algorithm=copy, rename column g to g2, alter d set default 2")
		require.ErrorContains(t, err, "stored PERIOD overload")
	})
}

func TestPeriodR2CopyWidening(t *testing.T) {
	for _, tc := range []struct {
		name string
		slot int32
	}{
		{"fresh", 7}, {"legacy", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := periodCopySource(t, "create table check_t(id int primary key, p int, g bigint as (period_add(p,1)) stored, constraint ck check (period_diff(p,200001) is not null))", tc.slot == 0)
			dst := rebuildPeriodCopy(t, mock, "modify p bigint")
			for fid, expr := range map[int32]*planpb.Expr{
				function.PERIOD_ADD:  FindColumn(dst.Cols, "g").GeneratedCol.Expr,
				function.PERIOD_DIFF: dst.Checks[0].Check,
			} {
				call := periodCall(t, expr, fid)
				require.Equal(t, function.EncodeOverloadID(fid, tc.slot), call.Func.Obj)
				require.NotNil(t, call.Args[0].GetCol(), "unexpected identity CAST after widening")
				require.Equal(t, int32(types.T_int64), call.Args[0].Typ.Id)
			}
			sensitive, err := AnalyzeTableDumpBindings(&mock.ctxt, dst, dst)
			require.NoError(t, err)
			require.True(t, sensitive)
		})
	}
}

func TestPeriodR2CopyNullableInput(t *testing.T) {
	for _, tc := range []struct{ from, to string }{{"smallint", "int"}, {"int", "bigint"}} {
		typ := tc.to
		t.Run(typ, func(t *testing.T) {
			mock := periodCopySource(t, "create table check_t(id int primary key, p "+tc.from+" not null, g bigint as (period_add(p,1)) stored)", true)
			// Released ordinary CASTs carried the NOT NULL input proof.
			// Current integer-argument casts can start conservatively nullable.
			g := FindColumn(mock.ctxt.tables["check_t"].Cols, "g")
			cast := periodCall(t, g.GeneratedCol.Expr, function.PERIOD_ADD).Args[0]
			require.NotNil(t, cast.GetF())
			cast.GetF().Func.Obj = function.EncodeOverloadID(function.CAST, 0)
			cast.Typ.NotNullable = true
			cast.GetF().Args[0].Typ.NotNullable = true
			cast.GetF().Args[1].Typ.NotNullable = true
			dst := rebuildPeriodCopy(t, mock, "modify p "+typ+" null")
			arg := periodCall(t, FindColumn(dst.Cols, "g").GeneratedCol.Expr, function.PERIOD_ADD).Args[0]
			require.False(t, arg.Typ.NotNullable)
			if typ == "int" {
				require.NotNil(t, arg.GetF())
				require.False(t, arg.GetF().Args[1].Typ.NotNullable)
				arg = arg.GetF().Args[0]
			}
			require.NotNil(t, arg.GetCol())
			require.False(t, arg.Typ.NotNullable)
		})
	}
}

func TestPeriodR2CopySibling(t *testing.T) {
	for _, decl := range []string{
		"g bigint as (period_add(p,1)+q) stored",
		"constraint ck check (period_diff(p,200001) is not null and q>=0)",
		"g bigint default (period_add(p,1)+q)",
	} {
		t.Run(decl, func(t *testing.T) {
			mock := periodCopySource(t, "create table check_t(id int primary key, p bigint, q int, "+decl+")", true)
			dst := rebuildPeriodCopy(t, mock, "modify q bigint")
			var expr *planpb.Expr
			fid := int32(function.PERIOD_ADD)
			if len(dst.Checks) > 0 {
				fid = function.PERIOD_DIFF
				expr = dst.Checks[0].Check
			} else if g := FindColumn(dst.Cols, "g"); g.GeneratedCol != nil {
				expr = g.GeneratedCol.Expr
			} else {
				expr = g.Default.Expr
			}
			call := periodCall(t, expr, fid)
			require.Equal(t, function.EncodeOverloadID(fid, 0), call.Func.Obj)
			require.Equal(t, int32(1), call.Args[0].GetCol().ColPos)
			seenQ := false
			require.NoError(t, planpb.VisitExprTree(expr, func(e *planpb.Expr) error {
				if c := e.GetCol(); c != nil && c.ColPos == 2 {
					seenQ = true
					require.Equal(t, int32(types.T_int64), e.Typ.Id)
				}
				return nil
			}))
			require.True(t, seenQ)
		})
	}
}

func TestPeriodR2CopyRejectLossy(t *testing.T) {
	for _, tc := range []struct{ source, target, operand string }{
		{"int", "bigint unsigned", "p"},
		{"int", "double", "p"},
		{"bigint unsigned", "bigint", "p"},
		{"double", "bigint", "p"},
		{"int", "bigint", "cast(p as signed)"},
	} {
		t.Run(tc.source+" to "+tc.target+" "+tc.operand, func(t *testing.T) {
			mock := periodCopySource(t, "create table check_t(id int primary key,p "+tc.source+",g bigint as (period_add("+tc.operand+",1)) stored)", true)
			_, err := runOneStmt(mock, t, "alter table check_t modify column p "+tc.target+", algorithm=copy")
			require.ErrorContains(t, err, "stored PERIOD overload")
		})
	}
	mock := periodCopySource(t, "create table check_t(id int primary key,p int,constraint ck check (period_diff(p,200001) is not null))", true)
	_, err := runOneStmt(mock, t, "alter table check_t modify p double, algorithm=copy")
	require.ErrorContains(t, err, "stored PERIOD overload")
}

func TestPeriodR2InternalCreateGuards(t *testing.T) {
	for _, decl := range []string{"as (period_add(p,1)) stored", "default (period_add(p,1))"} {
		t.Run(decl, func(t *testing.T) {
			mock := periodCopySource(t, "create table check_t(id int primary key,p int,g bigint "+decl+")", true)
			src := mock.ctxt.tables["check_t"]
			dst := DeepCopyTableDef(src, true)
			dst.Name = "recreated"
			FindColumn(dst.Cols, "p").Typ.Id = int32(types.T_float64)
			mock.ctxt.SetContext(WithPersistedDDLReplay(t.Context(), src, dst))
			_, err := runOneStmt(mock, t, "create table recreated(id int primary key,p double,g bigint "+decl+")")
			require.ErrorContains(t, err, "stored PERIOD overload")
		})
	}
}

func TestPeriodR2DirectPhysicalInput(t *testing.T) {
	// v4.2 also stored direct unsigned and floating-point columns. When
	// the new column is smaller its complete domain must fit the stored slot.
	for _, tc := range []struct {
		source string
		slot   int32
		next   types.T
		accept bool
	}{
		{"bigint", 0, types.T_int32, true},
		{"bigint", 0, types.T_uint32, true},
		{"bigint unsigned", 1, types.T_uint32, true},
		{"bigint unsigned", 1, types.T_int64, false},
		{"double", 4, types.T_float32, true},
		{"double", 4, types.T_int64, false},
		{"double", 11, types.T_uint64, false},
	} {
		t.Run(tc.source+" to "+tc.next.String(), func(t *testing.T) {
			mock := periodCopySource(t, "create table check_t(id int primary key,p "+tc.source+",g bigint as (period_add(p,1)) stored)", true)
			src := mock.ctxt.tables["check_t"]
			call := periodCall(t, FindColumn(src.Cols, "g").GeneratedCol.Expr, function.PERIOD_ADD)
			call.Func.Obj = function.EncodeOverloadID(function.PERIOD_ADD, tc.slot)
			if cast := call.Args[0].GetF(); cast != nil {
				call.Args[0] = cast.Args[0]
			}
			require.NotNil(t, call.Args[0].GetCol())
			dst := DeepCopyTableDef(src, true)
			typ := tc.next.ToType()
			FindColumn(dst.Cols, "p").Typ = makePlan2Type(&typ)
			replay := ddlReplayForTable(WithPersistedDDLReplay(t.Context(), src, dst), dst.Name)
			gen := replay.columns["g"].generated
			if !tc.accept {
				require.Nil(t, gen)
				return
			}
			require.NotNil(t, gen)
			after := periodCall(t, gen.Expr, function.PERIOD_ADD)
			require.Equal(t, call.Func.Obj, after.Func.Obj)
			require.Equal(t, call.Args[0].Typ.Id, after.Args[0].Typ.Id)
			require.Equal(t, function.EncodeOverloadID(function.CAST, 0), after.Args[0].GetF().Func.Obj)
			require.Equal(t, int32(tc.next), after.Args[0].GetF().Args[0].Typ.Id)
			FindColumn(dst.Cols, "g").GeneratedCol = gen
			// Executability alone is insufficient. An unsigned narrowing may
			// still fit slot 1 but the released binder chooses slot 0. The
			// publication guard exercises this rejection in the R3 tests.
			if tc.slot == 1 && tc.next == types.T_uint32 {
				_, err := AnalyzeTableDumpBindings(&mock.ctxt, dst, dst)
				require.ErrorContains(t, err, "cannot verify bound generated")
			} else {
				require.True(t, mustAnalyzeDumpBindings(t, &mock.ctxt, dst, dst))
			}
		})
	}
}

// COPY must leave a complete DDL or catalog-scope binding witness, including
// sibling casts and the physical PERIOD signature.
func TestPeriodR3CopyVerifier(t *testing.T) {
	for _, tc := range []struct {
		name, columns, clause string
	}{
		{"unsigned sibling", "p bigint, q int unsigned, constraint ck check (period_diff(p,200001) is not null and q>=0)", "modify q bigint unsigned"},
		{"decimal sibling", "p bigint, q int, constraint ck check (period_diff(p,200001) is not null and q+1.5>0)", "modify q bigint"},
		{"nullable to required", "p int, g bigint as (period_diff(p,200001)) stored", "modify p bigint not null"},
		{"required rename", "p bigint not null, q bigint not null, g bigint as (period_add(p,q)) stored", "rename column g to g2"},
		{"required add column", "p bigint not null, q bigint not null, g bigint as (period_add(p,q)) stored", "add column n int"},
		{"default sibling", "p bigint, q int unsigned, g decimal(30,1) default (period_add(p,1)+q+1.5)", "modify q bigint unsigned"},
		{"generated sibling", "p bigint, q int unsigned, g decimal(30,1) as (period_add(p,1)+q+1.5) stored", "modify q bigint unsigned"},
		{"new generated assignment", "p bigint, q int unsigned, g bigint as (period_add(p,1)+q) stored", "modify q bigint unsigned"},
		{"new default assignment", "p bigint, q int unsigned, g bigint default (period_add(p,1)+q)", "modify q bigint unsigned"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := periodCopySource(t, "create table check_t(id int primary key, "+tc.columns+")", true)
			src := mock.ctxt.tables["check_t"]
			for _, col := range src.Cols {
				// Catalog readback adds declaration nullability after binding.
				col.Typ.NotNullable = col.Default != nil && !col.Default.NullAbility
			}
			require.True(t, mustAnalyzeDumpBindings(t, &mock.ctxt, src, src))
			rebuildPeriodCopy(t, mock, tc.clause)
		})
	}
}

func TestPeriodR3CopyRejectUnverifiable(t *testing.T) {
	for _, decl := range []string{
		"g bigint as (period_add(p,q)) stored",
		"g bigint default (period_add(p,q))",
		"constraint ck check (period_diff(p,q) is not null)",
	} {
		for _, defect := range []string{"unsigned narrowing", "slot", "nullability"} {
			t.Run(decl+"/"+defect, func(t *testing.T) {
				mock := periodCopySource(t, "create table check_t(id int primary key,p bigint unsigned,q bigint,"+decl+")", false)
				src := mock.ctxt.tables["check_t"]
				// Independently reconstruct the actual v4.2 signature from its
				// SQL, then prove that the source is a valid archive binding.
				legacy, _, err := RecoverTableDumpV1BindingsForVerifiedRelease(&mock.ctxt, src)
				require.NoError(t, err)
				mock.ctxt.tables["check_t"] = legacy
				require.True(t, mustAnalyzeDumpBindings(t, &mock.ctxt, legacy, legacy))
				items := tableDumpExpressions(legacy)
				require.Len(t, items, 1)
				fid := int32(function.PERIOD_ADD)
				if items[0].kind == "check" {
					fid = function.PERIOD_DIFF
				}
				call := periodCall(t, items[0].expr, fid)
				require.Equal(t, function.EncodeOverloadID(fid, 1), call.Func.Obj)
				clause := "add column n int"
				switch defect {
				case "unsigned narrowing":
					clause = "modify p int unsigned"
				case "slot":
					call.Func.Obj = function.EncodeOverloadID(fid, 2)
				case "nullability":
					require.NoError(t, planpb.VisitExprTree(items[0].expr, func(e *planpb.Expr) error {
						if e.GetF() == call {
							e.Typ.NotNullable = true
						}
						return nil
					}))
				}
				if defect != "unsigned narrowing" {
					_, err := AnalyzeTableDumpBindings(&mock.ctxt, legacy, legacy)
					require.ErrorContains(t, err, "cannot verify bound")
				}
				p, err := runOneStmt(mock, t, "alter table check_t algorithm=copy, "+clause)
				if err == nil {
					alter := p.GetDdl().GetAlterTable()
					ctx, replayErr := WithAlterTableDDLReplay(t.Context(), mock.ctxt.DefaultDatabase(), alter.TableDef, alter.CopyTableDef)
					require.NoError(t, replayErr)
					mock.ctxt.SetContext(ctx)
					_, err = runOneStmt(mock, t, alter.CreateTmpTableSql)
				}
				require.ErrorContains(t, err, "cannot verify bound", "COPY must reject a tree without a DUMP witness")
			})
		}
	}
}

func TestPeriodR3CopyCatalogNullability(t *testing.T) {
	for _, tc := range []struct {
		clause string
		p, q   bool
	}{
		{"modify p bigint not null", true, true},
		{"modify p bigint null", false, true},
		{"modify p bigint null, modify q bigint null", false, false},
	} {
		t.Run(tc.clause, func(t *testing.T) {
			mock := periodCopySource(t, "create table check_t(id int primary key,p bigint not null,q bigint not null,g bigint as (period_add(p,q)) stored)", true)
			src := mock.ctxt.tables["check_t"]
			for _, col := range src.Cols {
				col.Typ.NotNullable = col.Default != nil && !col.Default.NullAbility
			}
			g := FindColumn(src.Cols, "g")
			call := periodCall(t, g.GeneratedCol.Expr, function.PERIOD_ADD)
			var period *planpb.Expr
			require.NoError(t, planpb.VisitExprTree(g.GeneratedCol.Expr, func(e *planpb.Expr) error {
				if e.GetF() == call {
					period = e
					period.Typ.NotNullable = true
					for _, arg := range call.Args {
						arg.Typ.NotNullable = true
					}
				}
				return nil
			}))
			var err error
			g.GeneratedCol.Expr, err = makePlan2AssignmentCastExprForColumn(t.Context(), period, g.Typ, "g")
			require.NoError(t, err)
			require.True(t, mustAnalyzeDumpBindings(t, &mock.ctxt, src, src))
			dst := rebuildPeriodCopy(t, mock, tc.clause)
			g = FindColumn(dst.Cols, "g")
			call = periodCall(t, g.GeneratedCol.Expr, function.PERIOD_ADD)
			require.Equal(t, tc.p, call.Args[0].Typ.NotNullable)
			require.Equal(t, tc.q, call.Args[1].Typ.NotNullable)
			require.NoError(t, planpb.VisitExprTree(g.GeneratedCol.Expr, func(e *planpb.Expr) error {
				if e.GetF() == call {
					require.Equal(t, tc.p && tc.q, e.Typ.NotNullable)
				}
				return nil
			}))
		})
	}
}
