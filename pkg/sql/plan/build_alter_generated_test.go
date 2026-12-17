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
	"context"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/require"
)

func TestAlterCopyPreservedGeneratedSourceProof(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*TableDef, *TableDef, *AlterTableContext)
		want   map[string]bool
	}{
		{"unchanged chain", nil, map[string]bool{"g": true, "h": true}},
		{"assignment cast", func(old, _ *TableDef, _ *AlterTableContext) {
			old.Cols[1].GeneratedCol.Expr = &pb.Expr{Expr: &pb.Expr_F{F: &pb.Function{Args: []*pb.Expr{
				old.Cols[1].GeneratedCol.Expr, {Expr: &pb.Expr_T{T: &pb.TargetType{}}},
			}}}}
		}, map[string]bool{"g": true, "h": true}},
		{"materialized g becomes ordinary while its old input changes", func(_, target *TableDef, _ *AlterTableContext) {
			target.Cols[0].Typ.Scale++
			target.Cols[1].GeneratedCol = nil
		}, map[string]bool{"g": true, "h": true}},
		{"destination acquires a non-null constraint", func(_, target *TableDef, _ *AlterTableContext) {
			target.Cols[1].GeneratedCol = nil
			target.Cols[1].Default = &pb.Default{NullAbility: false}
		}, map[string]bool{}},
		{"source type changed", func(_, target *TableDef, _ *AlterTableContext) { target.Cols[0].Typ.Scale++ }, map[string]bool{}},
		{"column reorder", func(_, target *TableDef, _ *AlterTableContext) {
			target.Cols[0], target.Cols[2] = target.Cols[2], target.Cols[0]
		}, map[string]bool{"g": true, "h": true}},
		{"source replaced", func(_, target *TableDef, ctx *AlterTableContext) {
			target.Cols[0].ColId = 99
			delete(ctx.changColDefMap, 1)
		}, map[string]bool{}},
		{"expression changed", func(_, target *TableDef, _ *AlterTableContext) { target.Cols[1].GeneratedCol.OriginString = "a+1" }, map[string]bool{}},
		{"unchanged virtual dependency", func(old, target *TableDef, _ *AlterTableContext) {
			old.Cols[1].GeneratedCol.IsStored = false
			target.Cols[1].GeneratedCol.IsStored = false
		}, map[string]bool{"g": true, "h": true}},
		{"invalid source position", func(old, _ *TableDef, _ *AlterTableContext) { old.Cols[1].GeneratedCol.Expr.GetCol().ColPos = -1 }, map[string]bool{}},
		{"cycle", func(old, _ *TableDef, _ *AlterTableContext) { old.Cols[1].GeneratedCol.Expr.GetCol().ColPos = 2 }, map[string]bool{}},
		{"generated rename", func(_, target *TableDef, ctx *AlterTableContext) {
			target.Cols[1].Name = "renamed"
			ctx.renameColumnSource("g", "renamed")
			ctx.changColDefMap[2].Name = "renamed"
		}, map[string]bool{"renamed": true, "h": true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			typ := pb.Type{Id: int32(types.T_int32), Width: 32}
			ref := func(pos int32) *pb.GeneratedCol {
				return &pb.GeneratedCol{IsStored: true, OriginString: "expression", Expr: &pb.Expr{Expr: &pb.Expr_Col{Col: &pb.ColRef{ColPos: pos}}}}
			}
			old := &TableDef{Name: "t", Cols: []*ColDef{
				{Name: "a", ColId: 1, Seqnum: 1, Typ: typ},
				{Name: "g", ColId: 2, Seqnum: 2, Typ: typ, GeneratedCol: ref(0)},
				{Name: "h", ColId: 3, Seqnum: 3, Typ: typ, GeneratedCol: ref(1)},
			}}
			target := DeepCopyTableDef(old, true)
			target.Name = "t_copy"
			ctx := initAlterTableContext(old, target, "db")
			if tc.change != nil {
				tc.change(old, target, ctx)
			}
			require.Equal(t, tc.want, alterCopyPreservedGeneratedColumns(old, target, ctx))
		})
	}
}

func TestCopyGeneratedColumnAdmission(t *testing.T) {
	for _, tc := range []struct {
		name, target string
		purpose      executor.InternalInsertPurpose
		stored, want bool
	}{
		{"ordinary insert", "t_copy", 0, true, false},
		{"ordinary virtual insert", "t_copy", 0, false, false},
		{"index backfill target", "t_copy", executor.InternalInsertIndexBackfill, true, false},
		{"other copy target", "other", executor.InternalInsertCopy, true, false},
		{"copy stored target", "t_copy", executor.InternalInsertCopy, true, true},
		{"copy virtual target", "t_copy", executor.InternalInsertCopy, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockCompilerContext(true)
			ctx := context.Background()
			if tc.purpose != 0 {
				ctx = context.WithValue(ctx, defines.InternalInsertOptionsKey{}, &executor.InternalInsertOptions{
					Purpose: tc.purpose, Dedup: &pb.AlterCopyOpt{TargetTableName: tc.target},
				})
			}
			mock.SetContext(ctx)
			builder := NewQueryBuilder(pb.Query_INSERT, mock, false, true)
			col := &ColDef{Name: "g", GeneratedCol: &pb.GeneratedCol{IsStored: tc.stored}}
			table := &TableDef{Name: "t_copy", Cols: []*ColDef{col}}
			cols, err := builder.getInsertColsFromStmt(tree.IdentifierList{"g"}, table)
			if tc.want {
				require.NoError(t, err)
				require.Equal(t, []string{"g"}, cols)
			} else {
				require.Error(t, err)
			}
		})
	}
}

func registerCopyTestTable(mock *MockOptimizer, table *TableDef) {
	for i, col := range table.Cols {
		col.ColId = uint64(i + 10)
	}
	table.TableType = catalog.SystemOrdinaryRel
	table.DbName = mock.ctxt.DefaultDatabase()
	mock.ctxt.tables[table.Name] = table
	mock.ctxt.objects[table.Name] = &ObjectRef{SchemaName: table.DbName, ObjName: table.Name}
}

func TestAlterCopyPendingGeneratedRename(t *testing.T) {
	mock := NewMockOptimizer(false)
	created, err := buildSingleStmt(mock, t, "create table r(id int primary key, d int, j int as (d+9) stored)")
	require.NoError(t, err)
	source := created.GetDdl().GetCreateTable().TableDef
	registerCopyTestTable(mock, source)

	alter, err := buildSingleStmt(mock, t, "alter table r algorithm=copy, "+
		"add g int as (d+1) stored, rename column g to h, "+
		"add g int as (d+100) stored, drop column g, add g int as (d+2) stored, "+
		"modify j int as (d+3) stored, rename column j to k")
	require.NoError(t, err)
	copy := alter.GetDdl().GetAlterTable()
	require.Contains(t, copy.CreateTmpTableSql, "`h` int GENERATED ALWAYS AS ((`d` + 1)) STORED")
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, copy.CreateTmpTableSql, 1)
	require.NoError(t, err)
	defer stmt.Free()
	create := stmt.(*tree.CreateTable)
	create.InheritedGenerated = tree.InheritedGenerated(copy.CopyTableDef)
	replayed, err := BuildPlan(mock.CurrentContext(), create, false)
	require.NoError(t, err)
	target := replayed.GetDdl().GetCreateTable().TableDef
	registerCopyTestTable(mock, target)

	proc := testutil.NewProcess(t)
	defer proc.Free()
	input := batch.NewWithSize(2)
	defer input.Clean(proc.Mp())
	input.SetRowCount(2)
	input.Vecs[1] = vector.NewVec(types.T_int32.ToType())
	require.NoError(t, vector.AppendFixed(input.Vecs[1], int32(7), false, proc.Mp()))
	require.NoError(t, vector.AppendFixed(input.Vecs[1], int32(8), false, proc.Mp()))
	for _, tc := range []struct {
		name string
		want []int32
	}{
		{"h", []int32{8, 9}},
		{"g", []int32{9, 10}},
		{"k", []int32{10, 11}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gen := FindColumn(target.Cols, tc.name).GeneratedCol
			require.NotNil(t, gen.Expr)
			eval, err := colexec.NewExpressionExecutor(proc, gen.Expr)
			require.NoError(t, err)
			defer eval.Free()
			out, err := eval.Eval(proc, []*batch.Batch{input}, nil)
			require.NoError(t, err)
			require.Equal(t, tc.want, vector.MustFixedColWithTypeCheck[int32](out))
		})
	}
	_, err = buildSingleStmt(mock, t, "insert into `"+target.Name+"`(id,d,h) values (2,8,0)")
	require.ErrorContains(t, err, "generated column")

	FindColumn(source.Cols, "j").GeneratedCol.Expr = nil
	_, err = buildSingleStmt(mock, t, "alter table r algorithm=copy, add spare int")
	require.ErrorContains(t, err, "lacks a bound expression")
}

func TestAlterCopyRetypesInheritedBindings(t *testing.T) {
	mock := NewMockOptimizer(false)
	const stamp = "'2024-01-02 03:04:05'"
	const check = "n>0 and convert_tz(d,'+00:00','+14:01') < '2025-01-01'"
	const generated = "n>0 and d=cast(" + stamp + " as timestamp)"
	created, err := buildSingleStmt(mock, t, "create table t(id int primary key, n int, d datetime(6), "+
		"g bool as ("+generated+") stored, constraint ck check("+check+"))")
	require.NoError(t, err)
	source := created.GetDdl().GetCreateTable().TableDef
	registerCopyTestTable(mock, source)

	// Model the released VARCHAR contract and released mixed comparison slot.
	ctx := mock.CurrentContext().GetContext()
	legacy := DeepCopyExpr(source.Checks[0].Check.GetF().Args[1].GetF().Args[0])
	legacy.Typ = makeSimplePlan2Type(types.T_varchar)
	legacyCompare, err := BindFuncExprImplByPlanExpr(ctx, "<", []*Expr{
		legacy, makePlan2StringConstExprWithType("2025-01-01"),
	})
	require.NoError(t, err)
	source.Checks[0].Check.GetF().Args[1] = legacyCompare
	legacyEqual := FindColumn(source.Cols, "g").GeneratedCol.Expr.GetF().Args[1]
	require.True(t, function.IsFullPrecisionTemporalComparison(legacyEqual.GetF().Func.Obj))
	legacyEqual.GetF().Func.Obj = function.EncodeOverloadID(function.EQUAL, 0)

	alter, err := buildSingleStmt(mock, t, "alter table t algorithm=copy, change column n n bigint")
	require.NoError(t, err)
	target := alter.GetDdl().GetAlterTable().CopyTableDef
	require.Equal(t, legacyCompare, target.Checks[0].Check.GetF().Args[1])
	require.Equal(t, legacyEqual, FindColumn(target.Cols, "g").GeneratedCol.Expr.GetF().Args[1])
	require.Equal(t, int32(types.T_int64), target.Checks[0].Check.GetF().Args[0].GetF().Args[0].Typ.Id)

	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.GetSessionInfo().TimeZone = time.UTC
	rows := batch.NewWithSize(3)
	defer rows.Clean(proc.Mp())
	rows.SetRowCount(2)
	rows.Vecs[1], err = vector.NewConstFixed(types.T_int64.ToType(), int64(1), 2, proc.Mp())
	require.NoError(t, err)
	rows.Vecs[2] = vector.NewVec(types.T_datetime.ToTypeWithScale(6))
	for _, text := range []string{"2024-01-02 03:04:05.123456", "2026-01-01 00:00:00"} {
		dt, err := types.ParseDatetime(text, 6)
		require.NoError(t, err)
		require.NoError(t, vector.AppendFixed(rows.Vecs[2], dt, false, proc.Mp()))
	}
	assertValues := func(expr *Expr, want []bool) {
		t.Helper()
		eval, err := colexec.NewExpressionExecutor(proc, expr)
		require.NoError(t, err)
		defer eval.Free()
		out, err := eval.Eval(proc, []*batch.Batch{rows}, nil)
		require.NoError(t, err)
		require.False(t, out.IsNull(1))
		require.Equal(t, want, vector.MustFixedColWithTypeCheck[bool](out))
	}
	assertValues(target.Checks[0].Check, []bool{true, false})
	assertValues(FindColumn(target.Cols, "g").GeneratedCol.Expr, []bool{true, false})

	alter, err = buildSingleStmt(mock, t, "alter table t algorithm=copy, change column n n bigint, "+
		"modify g bool as ("+generated+") stored")
	require.NoError(t, err)
	fresh := FindColumn(alter.GetDdl().GetAlterTable().CopyTableDef.Cols, "g").GeneratedCol.Expr
	assertValues(fresh, []bool{false, false})
	// MODIFY can also widen a CHECK input when there is no generated dependency.
	checkOnly := DeepCopyTableDef(source, true)
	checkOnly.Name = "check_only"
	checkOnly.Cols = append(checkOnly.Cols[:3], checkOnly.Cols[4:]...)
	registerCopyTestTable(mock, checkOnly)
	alter, err = buildSingleStmt(mock, t, "alter table check_only algorithm=copy, modify n bigint")
	require.NoError(t, err)
	assertValues(alter.GetDdl().GetAlterTable().CopyTableDef.Checks[0].Check, []bool{true, false})

	_, err = buildSingleStmt(mock, t, "alter table t algorithm=copy, change d d datetime(3)")
	require.ErrorContains(t, err, "cannot preserve binding")
}

func TestAlterCopyRejectsSwappedCheckOccurrences(t *testing.T) {
	mock := NewMockOptimizer(false)
	created, err := buildSingleStmt(mock, t, "create table c(id int primary key, a int, b int, "+
		"constraint ck check(a>b and a>0))")
	require.NoError(t, err)
	source := created.GetDdl().GetCreateTable().TableDef
	registerCopyTestTable(mock, source)
	a, b := FindColumn(source.Cols, "a"), FindColumn(source.Cols, "b")
	a.Name, b.Name = b.Name, a.Name
	a.OriginName, b.OriginName = b.OriginName, a.OriginName
	_, err = buildSingleStmt(mock, t, "alter table c algorithm=copy, modify column a bigint")
	require.ErrorContains(t, err, "CHECK constraint 'ck' changed column dependencies")
}

func TestAlterCopyRetypesQuotedGeneratedReference(t *testing.T) {
	mock := NewMockOptimizer(false)
	created, err := buildSingleStmt(mock, t, "create table q(id int primary key, `1` int, g bigint as (`1`) stored)")
	require.NoError(t, err)
	source := created.GetDdl().GetCreateTable().TableDef
	registerCopyTestTable(mock, source)
	require.Equal(t, "`1`", FindColumn(source.Cols, "g").GeneratedCol.OriginString)

	const alter = "alter table q algorithm=copy, change column `1` `1` bigint"
	p, err := buildSingleStmt(mock, t, alter)
	require.NoError(t, err)
	bound := FindColumn(p.GetDdl().GetAlterTable().CopyTableDef.Cols, "g").GeneratedCol.Expr
	require.Equal(t, int32(types.T_int64), bound.Typ.Id)
	require.Equal(t, int32(1), bound.GetCol().ColPos)

	FindColumn(source.Cols, "g").GeneratedCol.OriginString = "1"
	_, err = buildSingleStmt(mock, t, alter)
	require.ErrorContains(t, err, "generated column 'g' changed column dependencies")
}

func TestRepartitionCopyCheckAdmission(t *testing.T) {
	mock := NewMockOptimizer(false)
	const columns = "(id int primary key, ts timestamp(6), g datetime(6) as " +
		"(convert_tz(ts,'+00:00','+00:00')) stored, body varchar(40), constraint ck check(g=convert_tz(ts,'+00:00','+00:00'))"
	var indexes []*pb.IndexDef
	for _, name := range []string{"src", "dst", "other"} {
		ddl := "create table " + name + columns
		if name == "dst" {
			ddl += ", key sk(ts), index mi using master(body), fulltext index ft(body)"
		}
		p, err := buildSingleStmt(mock, t, ddl+") partition by hash(id) partitions 2")
		require.NoError(t, err)
		create := p.GetDdl().GetCreateTable()
		table := create.TableDef
		table.Cols = append(table.Cols, MakeRowIdColDef())
		registerCopyTestTable(mock, table)
		if name == "dst" {
			indexes = table.Indexes
			require.Len(t, indexes, 3)
			for _, indexTable := range create.IndexTables {
				indexTable.Cols = append(indexTable.Cols, MakeRowIdColDef())
				registerCopyTestTable(mock, indexTable)
			}
		}
	}
	proc := testutil.NewProcess(t)
	defer proc.Free()
	writerZone := time.FixedZone("UTC+08", 8*3600)
	const wallTime = "2024-01-02 11:04:05.123456"
	written, err := types.ParseTimestamp(writerZone, wallTime, 6)
	require.NoError(t, err)
	materialized, err := types.ParseDatetime(wallTime, 6)
	require.NoError(t, err)
	row := batch.NewWithSize(4)
	defer row.Clean(proc.Mp())
	row.SetRowCount(1)
	row.Vecs[1], err = vector.NewConstFixed(types.T_timestamp.ToTypeWithScale(6), written, 1, proc.Mp())
	require.NoError(t, err)
	row.Vecs[2], err = vector.NewConstFixed(types.T_datetime.ToTypeWithScale(6), materialized, 1, proc.Mp())
	require.NoError(t, err)
	for _, tc := range []struct {
		zone *time.Location
		want bool
	}{{writerZone, true}, {time.UTC, false}} {
		t.Run(tc.zone.String(), func(t *testing.T) {
			proc.GetSessionInfo().TimeZone = tc.zone
			eval, err := colexec.NewExpressionExecutor(proc, mock.ctxt.tables["src"].Checks[0].Check)
			require.NoError(t, err)
			defer eval.Free()
			out, err := eval.Eval(proc, []*batch.Batch{row}, nil)
			require.NoError(t, err)
			require.False(t, out.IsNull(0))
			require.Equal(t, tc.want, vector.GetFixedAtWithTypeCheck[bool](out, 0))
		})
	}

	ctx := mock.ctxt.GetContext()
	opts := executor.StatementOption{}.WithRepartitionCopy(mock.ctxt.DefaultDatabase(), "src", "dst", nil)
	for _, tc := range []struct {
		name, sql string
		options   *executor.InternalInsertOptions
		wantCheck bool
	}{
		{"unchanged image", "insert into dst(id,ts,g,body) select id,ts,g,body from src", opts.InternalInsertOptions(), false},
		{"transformed image", "insert into dst(id,ts,g,body) select id,ts,g + interval 1 second,body from src", opts.InternalInsertOptions(), true},
		{"other source", "insert into dst(id,ts,g,body) select id,ts,g,body from other", opts.InternalInsertOptions(), true},
		{"other target", "insert into other(id,ts) select id,ts from src", opts.InternalInsertOptions(), true},
		{"user DML", "insert into dst(id,ts) values(2,'2024-01-02 11:04:05.123456')", nil, true},
	} {
		for _, planner := range []string{"modern", "legacy"} {
			t.Run(planner+"/"+tc.name, func(t *testing.T) {
				mock.ctxt.SetContext(context.WithValue(ctx, defines.InternalInsertOptionsKey{}, tc.options))
				defer mock.ctxt.SetContext(ctx)
				stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, tc.sql, 1)
				require.NoError(t, err)
				defer stmt.Free()
				var query *pb.Query
				if planner == "modern" {
					// Exercise the modern binder directly so a legacy fallback
					// cannot silently stand in for this test.
					builder := NewQueryBuilder(pb.Query_INSERT, mock.CurrentContext(), false, true)
					bindCtx := NewBindContext(builder, nil)
					rootID, err := builder.bindInsert(stmt.(*tree.Insert), bindCtx)
					require.NoError(t, err)
					builder.appendStep(rootID)
					query, err = builder.createQuery()
					require.NoError(t, err)
					require.NoError(t, builder.finishIrregularIndexMaintenance(query, bindCtx))
				} else {
					p, err := buildInsert(stmt.(*tree.Insert), mock.CurrentContext(), false)
					require.NoError(t, err)
					query = p.GetQuery()
				}
				found := false
				for _, node := range query.Nodes {
					for _, filter := range node.FilterList {
						found = found || filter.GetF().GetFunc().GetObjName() == "_check_constraint_assert"
					}
				}
				require.Equal(t, tc.wantCheck, found)
				if !tc.wantCheck {
					insertTargets := make(map[string]int)
					for _, root := range query.Steps {
						node := query.Nodes[root]
						if node.NodeType == pb.Node_INSERT {
							insertTargets[node.InsertCtx.Ref.ObjName]++
						}
						for _, update := range node.UpdateCtxList {
							if len(update.InsertCols) > 0 {
								insertTargets[update.ObjRef.ObjName]++
							}
						}
					}
					require.Equal(t, 1, insertTargets["dst"])
					for _, index := range indexes {
						require.Equal(t, 1, insertTargets[index.IndexTableName], index.IndexName)
					}
					for _, node := range query.Nodes {
						for _, projection := range node.ProjectList {
							require.False(t, exprContainsFunc(projection, "convert_tz"),
								"the repartition projection should copy the materialized column")
						}
					}
				}
			})
		}
	}
}
