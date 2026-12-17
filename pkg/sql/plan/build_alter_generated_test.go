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

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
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
			target.Cols[1].GeneratedCol.Expr = DeepCopyExpr(old.Cols[1].GeneratedCol.Expr)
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
		{"different binding with identical display", func(old, target *TableDef, _ *AlterTableContext) {
			old.Cols[1].GeneratedCol.OriginString = "1"
			old.Cols[1].GeneratedCol.Expr = MakePlan2Int64ConstExprWithType(1)
			target.Cols[1].GeneratedCol.OriginString = "1"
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

func TestAlterCopyGeneratedFinalSchema(t *testing.T) {
	for _, tc := range []struct {
		name, definition, alter, generated, want string
		row                                      map[string]string
		preserve                                 bool
	}{
		{"move input", "id int primary key, a int, b int, g int as (a+b) stored, unique key uk(g)",
			"change a a int first", "g", "11", map[string]string{"a": "1", "b": "10"}, true},
		{"move generated first", "id int primary key, g int as (id) stored, b int, x int",
			"modify g int as (b) stored first", "g", "7", map[string]string{"id": "1", "b": "7", "x": "91"}, false},
		{"move generated last", "id int primary key, g int as (a+1) stored, a int, b int",
			"modify g int as (a+1) stored after b", "g", "2", map[string]string{"a": "1", "b": "100"}, true},
		{"change generated last", "id int primary key, g int as (a+1) stored, a int, b int",
			"change g g int as (b+1) stored after b", "g", "101", map[string]string{"a": "1", "b": "100"}, false},
		{"integer carrier", "id int primary key, a int, b int, g int as (a+b) stored, unique key uk(g)",
			"change a a bigint", "g", "3", map[string]string{"a": "1", "b": "2"}, false},
		{"decimal scale", "id int primary key, d decimal(10,2), g decimal(20,2) as (d+1) stored",
			"change d d decimal(12,4)", "g", "2.25", map[string]string{"d": "1.2500"}, false},
		{"decimal carrier", "id int primary key, d decimal(10,2), g decimal(20,2) as (d+1) stored",
			"change d d decimal(24,4)", "g", "2.25", map[string]string{"d": "1.2500"}, false},
		{"explicit cast", "id int primary key, d decimal(10,2), g decimal(20,4) as (cast(d as decimal(10,2))+1) stored",
			"change d d decimal(24,4)", "g", "2.2500", map[string]string{"d": "1.2467"}, false},
		{"forward ref after dropping composite PK", "a int, b int, primary key(a,b)",
			"add g int as (d+1) stored first, add d int after b, drop primary key", "g", "8", map[string]string{"d": "7"}, false},
		{"equal display text", "id int primary key, `1` int, g int as (1) stored, unique key uk(g)",
			"modify g int as (`1`) stored", "g", "7", map[string]string{"1": "7"}, false},
		{"transitive change", "id int primary key, a int, g int as (1) stored, h int as (g+1) stored, unique key uk(h)",
			"modify g int as (a) stored", "h", "8", map[string]string{"g": "7"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opt := NewMockOptimizer(true)
			created, err := runOneStmt(opt, t, "create table t ("+tc.definition+")")
			require.NoError(t, err)
			src := created.GetDdl().GetCreateTable().GetTableDef()
			for i, col := range src.Cols {
				col.ColId, col.Seqnum = uint64(i+1), uint32(i+1)
			}
			src.DbName = "tpch"
			cc := opt.CurrentContext().(*MockCompilerContext)
			cc.tables["t"] = src
			cc.objects["t"] = &ObjectRef{ObjName: "t"}
			p, err := runOneStmt(opt, t, "alter table t "+tc.alter+", algorithm=copy")
			require.NoError(t, err)
			alter := p.GetDdl().GetAlterTable()
			require.Equal(t, tc.preserve, AlterCopyPreservedGeneratedColumns(alter, nil)[tc.generated])
			if tc.name == "equal display text" {
				require.Equal(t, "`1`", FindColumn(alter.CopyTableDef.Cols, "g").GeneratedCol.OriginString)
				require.Empty(t, alter.Options.SkipIndexesCopy)
			}
			stmt, err := mysql.ParseOne(t.Context(), alter.CreateTmpTableSql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			create := stmt.(*tree.CreateTable)
			create.InheritedGenerated = alter.CopyTableDef.Cols
			bound, err := BuildPlan(cc, create, false)
			require.NoError(t, err)
			dst := bound.GetDdl().GetCreateTable().GetTableDef()
			got, err := evalLegacyRow(t, dst, FindColumn(dst.Cols, tc.generated).GeneratedCol.Expr, tc.row)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
			for _, def := range dst.Defs {
				for _, property := range def.GetProperties().GetProperties() {
					if property.Key == catalog.SystemRelAttr_CreateSQL {
						require.NotContains(t, property.Value, "AS (NULL)")
						if tc.name == "equal display text" {
							require.Contains(t, property.Value, "AS (`1`)")
						}
						return
					}
				}
			}
			t.Fatal("missing CREATE SQL catalog property")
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
