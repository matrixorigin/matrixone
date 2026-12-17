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

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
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
		{"assignment cast", func(old, target *TableDef, _ *AlterTableContext) {
			old.Cols[1].GeneratedCol.Expr = &pb.Expr{Expr: &pb.Expr_F{F: &pb.Function{Args: []*pb.Expr{
				old.Cols[1].GeneratedCol.Expr, {Expr: &pb.Expr_T{T: &pb.TargetType{}}},
			}}}}
			target.Cols[1].GeneratedCol = DeepCopyGeneratedCol(old.Cols[1].GeneratedCol)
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
			target.Cols[1].GeneratedCol.Expr.GetCol().ColPos = 2
		}, map[string]bool{"g": true, "h": true}},
		{"source replaced", func(_, target *TableDef, ctx *AlterTableContext) {
			target.Cols[0].ColId = 99
			delete(ctx.changColDefMap, 1)
		}, map[string]bool{}},
		{"expression changed", func(_, target *TableDef, _ *AlterTableContext) { target.Cols[1].GeneratedCol.OriginString = "a+1" }, map[string]bool{}},
		{"bound expression changed under the same origin SQL", func(_, target *TableDef, _ *AlterTableContext) {
			target.Cols[1].GeneratedCol.Expr = &pb.Expr{Expr: &pb.Expr_F{F: &pb.Function{Args: []*pb.Expr{
				target.Cols[1].GeneratedCol.Expr, {Expr: &pb.Expr_T{T: &pb.TargetType{}}},
			}}}}
		}, map[string]bool{}},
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

func TestAlterCopyCheckRenameKeepsIdentifierAndLiteral(t *testing.T) {
	mock := newAutoIncrementAlterOptimizer()
	table := mock.ctxt.tables["auto_incr_t"]
	table.Cols[1].OriginName = "v"
	stmt := "case when `v` is null then false else `v` > 0 and concat('v', `v`) <> 'v' end"
	check, err := parsers.ParseOne(t.Context(), dialect.MYSQL, "select "+stmt, 1)
	require.NoError(t, err)
	defer check.Free()
	expr := check.(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr
	require.NoError(t, appendCheckDef(mock.CurrentContext(), table, "ck", expr, -1))
	alter, err := buildSingleStmt(mock, t, "alter table constraint_test.auto_incr_t algorithm=copy, rename column v to b, add column v int first")
	require.NoError(t, err)
	rebound := alter.GetDdl().GetAlterTable().CopyTableDef
	require.Equal(t, "v", rebound.Cols[0].Name)
	require.Equal(t, "b", rebound.Cols[2].Name)
	require.Len(t, rebound.Checks, 1)
	require.Contains(t, rebound.Checks[0].OriginSql, "`b` > 0")
	require.Contains(t, rebound.Checks[0].OriginSql, "'v'")
	references := 0
	require.True(t, remapSchemaExprColumns(rebound.Checks[0].Check, func(pos int32) (int32, bool) {
		require.EqualValues(t, 2, pos)
		references++
		return pos, true
	}))
	require.Positive(t, references)
}

func TestAlterCopyRejectsStaleCheckSQL(t *testing.T) {
	mock := NewMockOptimizer(false)
	source, err := buildTestCreateTableStmt(mock, "create table t(a int, b int, constraint ck check(a>0))")
	require.NoError(t, err)
	for i, col := range source.Cols {
		col.ColId, col.Seqnum = uint64(i+1), uint32(i)
	}
	mock.ctxt.tables[source.Name] = source
	mock.ctxt.objects[source.Name] = &ObjectRef{SchemaName: mock.ctxt.DefaultDatabase(), ObjName: source.Name}
	for _, oldSQL := range []string{"`b` > 0", "`dropped_name` > 0"} {
		t.Run(oldSQL, func(t *testing.T) {
			source.Checks[0].OriginSql = oldSQL
			_, err := buildSingleStmt(mock, t, "alter table t algorithm=copy, change column a a bigint")
			require.ErrorContains(t, err, "stored SQL")
		})
	}
}

func TestBindUnixTimestampKeepsCatalogResultScale(t *testing.T) {
	ts := makePlan2TimestampConstExprWithType(int64(types.UnixToTimestamp(1)))
	ts.Typ.Scale = 3
	expr, err := BindFuncExprImplByPlanExpr(t.Context(), "unix_timestamp", []*Expr{ts})
	require.NoError(t, err)
	require.EqualValues(t, 3, expr.Typ.Scale)
	inner := expr.GetF().GetArgs()[0]
	require.EqualValues(t, 6, inner.Typ.Scale)
	require.Equal(t, function.EncodeOverloadID(function.UNIX_TIMESTAMP, 5), inner.GetF().GetFunc().GetObj())
}
