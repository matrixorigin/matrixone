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
	"strings"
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
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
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
		{"decimal widened implicit sum", "id int primary key, d decimal(10,2), g decimal(20,4) as (d+1) stored, unique key uk(g)",
			"change d d decimal(12,4)", "g", "2.2567", map[string]string{"d": "1.2567"}, false},
		{"decimal widened greatest", "id int primary key, d decimal(4,1), e decimal(8,2), g decimal(12,4) as (greatest(d,e)) stored, unique key uk(g)",
			"change d d decimal(10,4)", "g", "1.2341", map[string]string{"d": "1.2341", "e": "0"}, false},
		{"decimal widened mixed carrier", "id int primary key, d decimal(4,1), e decimal(8,2), g decimal(24,4) as (d+e) stored",
			"change d d decimal(20,4)", "g", "1.2342", map[string]string{"d": "1.2342", "e": "0"}, false},
		{"decimal widened comparison", "id int primary key, d decimal(4,1), e decimal(8,2), g bool as (d>e) stored",
			"change d d decimal(10,4)", "g", "true", map[string]string{"d": "1.2341", "e": "1.23"}, false},
		{"time widened implicit sum", "id int primary key, tm time(1), g decimal(20,4) as (tm+1) stored",
			"change tm tm time(4)", "g", "2.2341", map[string]string{"tm": "00:00:01.2341"}, false},
		{"datetime widened implicit sum", "id int primary key, tm datetime(1), g decimal(24,4) as (tm+1) stored",
			"change tm tm datetime(4)", "g", "20240101000002.2341", map[string]string{"tm": "2024-01-01 00:00:01.2341"}, false},
		{"modify and rename", "id int primary key, a int, b int, g int as (a) stored",
			"modify g int as (b) stored, rename column g to g2", "g2", "100", map[string]string{"a": "1", "b": "100"}, false},
		{"change type and rename", "id int primary key, a int, b int, g int as (a) stored",
			"modify g bigint as (b) stored, rename column g to g2", "g2", "100", map[string]string{"a": "1", "b": "100"}, false},
		{"modify and drop default", "id int primary key, a int, b int, g int as (a) stored",
			"modify g int as (b) stored, alter column g drop default", "g", "100", map[string]string{"a": "1", "b": "100"}, false},
		{"modify and set visibility", "id int primary key, a int, b int, g int as (a) stored",
			"modify g int as (b) stored, alter column g set visible", "g", "100", map[string]string{"a": "1", "b": "100"}, false},
		{"add and rename", "id int primary key, a int, b int",
			"add g int as (b) stored, rename column g to g2", "g2", "100", map[string]string{"a": "1", "b": "100"}, false},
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
			create.InheritedGenerated = tree.InheritedGeneratedForReplay(alter.CopyTableDef)
			bound, err := BuildPlan(cc, create, false)
			require.NoError(t, err)
			dst := bound.GetDdl().GetCreateTable().GetTableDef()
			got, err := evalLegacyRow(t, dst, FindColumn(dst.Cols, tc.generated).GeneratedCol.Expr, tc.row)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
			for _, def := range dst.Defs {
				for _, property := range def.GetProperties().GetProperties() {
					if property.Key == catalog.SystemRelAttr_CreateSQL {
						require.NotContains(t, strings.ToLower(property.Value), "as (null)")
						if tc.name == "equal display text" {
							require.Contains(t, strings.ToLower(property.Value), "as (`1`)")
						}
						return
					}
				}
			}
			t.Fatal("missing CREATE SQL catalog property")
		})
	}

	t.Run("modify and reject invisible", func(t *testing.T) {
		opt := NewMockOptimizer(true)
		created, err := runOneStmt(opt, t, "create table t (id int primary key, a int, b int, g int as (a) stored)")
		require.NoError(t, err)
		cc := opt.CurrentContext().(*MockCompilerContext)
		cc.tables["t"], cc.objects["t"] = created.GetDdl().GetCreateTable().TableDef, &ObjectRef{ObjName: "t"}
		_, err = runOneStmt(opt, t, "alter table t modify g int as (b) stored, alter column g set invisible, algorithm=copy")
		require.ErrorContains(t, err, "not supported: invisible columns")
	})

}

func TestAlterCopyGeneratedExprEqualWithIdenticalOrigin(t *testing.T) {
	src := &pb.GeneratedCol{OriginString: "a", Expr: MakePlan2Int64ConstExprWithType(1)}
	dst := &pb.GeneratedCol{OriginString: "a", Expr: MakePlan2Int64ConstExprWithType(2)}
	require.Equal(t, src.OriginString, dst.OriginString)
	require.False(t, alterCopyGeneratedExprEqual(src.Expr, dst.Expr, nil))
	require.True(t, alterCopyGeneratedExprEqual(src.Expr, DeepCopyExpr(src.Expr), nil))
}

func TestAlterCopyAddGeneratedCharsetMatchesCreate(t *testing.T) {
	for _, tc := range []struct{ table, charset string }{
		{"charset_generated_plain", ""},
		{"charset_generated_explicit", " character set utf8mb4 collate utf8mb4_bin"},
	} {
		t.Run(tc.table, func(t *testing.T) {
			opt := NewMockOptimizer(true)
			baseDDL := "create table " + tc.table + " (id int primary key, payload varchar(20), n int not null"
			names := []string{"copied", "fixed", "pk_ref", "nn_ref"}
			generated := []string{
				"copied varchar(20)" + tc.charset + " generated always as (payload) stored",
				"fixed varchar(20)" + tc.charset + " generated always as ('a') stored",
				// Catalog readers mark PRIMARY KEY and NOT NULL columns as non-nullable.
				"pk_ref int generated always as (id + 1) stored",
				"nn_ref int generated always as (n) stored",
			}
			src, err := runOneStmt(opt, t, baseDDL+")")
			require.NoError(t, err)
			source := src.GetDdl().GetCreateTable().TableDef
			source.DbName = "tpch"
			for i, col := range source.Cols {
				col.ColId, col.Seqnum = uint64(i+1), uint32(i+1)
				col.Typ.Table = tc.table
				col.Typ.NotNullable = col.Default != nil && !col.Default.NullAbility
			}
			require.True(t, FindColumn(source.Cols, "id").Typ.NotNullable)
			require.True(t, FindColumn(source.Cols, "n").Typ.NotNullable)
			cc := opt.CurrentContext().(*MockCompilerContext)
			cc.tables[tc.table], cc.objects[tc.table] = source, &ObjectRef{ObjName: tc.table}

			p, err := runOneStmt(opt, t, "alter table "+tc.table+" add column "+strings.Join(generated, ", add column ")+", algorithm=copy")
			require.NoError(t, err)
			alter := p.GetDdl().GetAlterTable()
			stmt, err := mysql.ParseOne(t.Context(), alter.CreateTmpTableSql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			create := stmt.(*tree.CreateTable)
			create.InheritedGenerated = tree.InheritedGeneratedForReplay(alter.CopyTableDef)
			replacement, err := BuildPlan(cc, create, false)
			require.NoError(t, err)
			direct, err := runOneStmt(opt, t, baseDDL+", "+strings.Join(generated, ", ")+")")
			require.NoError(t, err)

			for _, dst := range []*TableDef{alter.CopyTableDef, replacement.GetDdl().GetCreateTable().TableDef} {
				for _, name := range names {
					got := FindColumn(dst.Cols, name).GeneratedCol
					want := FindColumn(direct.GetDdl().GetCreateTable().TableDef.Cols, name).GeneratedCol
					refs := 0
					require.NoError(t, visitPlanExprTree(got.Expr, func(expr *Expr) error {
						if expr.GetCol() != nil {
							refs++
							require.Empty(t, expr.Typ.Table, name)
							require.False(t, expr.Typ.NotNullable, name)
						}
						return nil
					}))
					require.Equal(t, name != "fixed", refs == 1, name)
					wantBytes, err := want.Marshal()
					require.NoError(t, err)
					gotBytes, err := got.Marshal()
					require.NoError(t, err)
					require.Equal(t, wantBytes, gotBytes, name)
				}
			}
			for _, name := range []string{"id", "payload", "n"} {
				col := FindColumn(source.Cols, name)
				require.Equal(t, tc.table, col.Typ.Table, name)
				require.Equal(t, name != "payload", col.Typ.NotNullable, name)
			}
		})
	}
}

// A dependency type change rebinds the stored origin against catalog-loaded
// columns. The generated column's own catalog type becomes the cast target.
func TestAlterCopyGeneratedRebindDetachesCatalogType(t *testing.T) {
	opt := NewMockOptimizer(true)
	const generated = "g int as (coalesce(a, id)) stored not null"
	created, err := runOneStmt(opt, t, "create table t (id int primary key, a int, "+generated+")")
	require.NoError(t, err)
	direct, err := runOneStmt(opt, t, "create table fresh (id int primary key, a bigint, "+generated+")")
	require.NoError(t, err)
	src := created.GetDdl().GetCreateTable().TableDef
	src.DbName = "tpch"
	for i, col := range src.Cols {
		col.ColId, col.Seqnum = uint64(i+1), uint32(i+1)
		col.Typ.Table = "t"
		col.Typ.NotNullable = col.Default != nil && !col.Default.NullAbility
	}
	require.True(t, FindColumn(src.Cols, "id").Typ.NotNullable)
	require.True(t, FindColumn(src.Cols, "g").Typ.NotNullable)
	cc := opt.CurrentContext().(*MockCompilerContext)
	cc.tables["t"], cc.objects["t"] = src, &ObjectRef{ObjName: "t"}

	p, err := runOneStmt(opt, t, "alter table t change a a bigint, algorithm=copy")
	require.NoError(t, err)
	alter := p.GetDdl().GetAlterTable()
	require.Equal(t, "t", FindColumn(alter.CopyTableDef.Cols, "g").Typ.Table)
	require.True(t, FindColumn(alter.CopyTableDef.Cols, "g").Typ.NotNullable)
	stmt, err := mysql.ParseOne(t.Context(), alter.CreateTmpTableSql, 1)
	require.NoError(t, err)
	defer stmt.Free()
	create := stmt.(*tree.CreateTable)
	create.InheritedGenerated = tree.InheritedGeneratedForReplay(alter.CopyTableDef)
	replacement, err := BuildPlan(cc, create, false)
	require.NoError(t, err)

	wantBytes, err := FindColumn(direct.GetDdl().GetCreateTable().TableDef.Cols, "g").GeneratedCol.Marshal()
	require.NoError(t, err)
	for _, dst := range []*TableDef{alter.CopyTableDef, replacement.GetDdl().GetCreateTable().TableDef} {
		got := FindColumn(dst.Cols, "g").GeneratedCol
		cast := got.Expr.GetF()
		require.NotNil(t, cast)
		require.Contains(t, []string{"cast", "cast_strict"}, cast.Func.ObjName)
		require.Len(t, cast.Args, 2)
		require.NotNil(t, cast.Args[1].GetT())
		for _, typ := range []Type{got.Expr.Typ, cast.Args[1].Typ} {
			require.Equal(t, int32(types.T_int32), typ.Id)
			require.Empty(t, typ.Table)
			require.False(t, typ.NotNullable)
		}
		gotBytes, err := got.Marshal()
		require.NoError(t, err)
		require.Equal(t, wantBytes, gotBytes)
	}
	require.Equal(t, "t", FindColumn(src.Cols, "id").Typ.Table)
	require.True(t, FindColumn(src.Cols, "id").Typ.NotNullable)
}

func TestAlterCopyGeneratedRebindMatchesCreate(t *testing.T) {
	for _, tc := range []struct {
		name, before, after, columns string
		row                          map[string]string
		want                         []string
	}{
		{"integer to decimal", "a int", "a decimal(10,2)",
			"g decimal(20,2) as (a+1) stored, h bigint as (cast(a as signed)) stored, unique key uk(g)",
			map[string]string{"a": "1.25"}, []string{"2.25", "1"}},
		{"datetime literal", "dt datetime(1)", "dt datetime(4)", "g bool as (dt = '2024-01-01 00:00:01.2341') stored",
			map[string]string{"dt": "2024-01-01 00:00:01.2341"}, []string{"true"}},
		{"timestamp comparison", "ts timestamp(1)", "ts timestamp(4)", "dt datetime(4), g bool as (dt = ts) stored",
			map[string]string{"dt": "2024-01-01 00:00:01.2341", "ts": "2024-01-01 00:00:01.2341"}, []string{"true"}},
		{"interval lowering", "dt datetime(1)", "dt datetime(4)",
			"g datetime(4) as (date_add(dt, interval 1 second)) stored, h datetime(4) as (dt + interval 1 second) stored",
			map[string]string{"dt": "2024-01-01 00:00:01.2341"}, []string{"2024-01-01 00:00:02.2341", "2024-01-01 00:00:02.2341"}},
		{"fractional date_sub", "dt datetime(1)", "dt datetime(4)",
			"g datetime(4) as (date_sub(dt, interval 0.1001 second)) stored",
			map[string]string{"dt": "2024-01-01 00:00:01.2341"}, []string{"2024-01-01 00:00:01.1340"}},
		{"generated dependency", "a int, g int as (a+1) stored", "a int, g bigint as (a+1) stored",
			"h bigint as (g+1) stored", map[string]string{"a": "7"}, []string{"8", "9"}},
		{"enum binary", "v enum('red','blue')", "v enum('blue','red')",
			"g bool as (v = 'red') stored, h bool as (v != 'red') stored, j bool as (v <=> 'red') stored, k int as (g+1) stored",
			map[string]string{"v": "2"}, []string{"true", "false", "true", "2"}},
		{"enum general ci", "v enum('red','blue') collate utf8mb4_general_ci", "v enum('blue','red') collate utf8mb4_general_ci",
			"g bool as (v = 'RED') stored, h bool as (v <> 'RED') stored, j bool as (v <=> 'RED') stored, k int as (g+1) stored",
			map[string]string{"v": "2"}, []string{"true", "false", "true", "2"}},
		{"set", "v set('a','b')", "v set('b','a')",
			"g bool as (v = 'a') stored, h bigint as (find_in_set('a',v)) stored",
			map[string]string{"v": "2"}, []string{"true", "1"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opt := NewMockOptimizer(true)
			created, err := runOneStmt(opt, t, "create table t (id int primary key, "+tc.before+", "+tc.columns+")")
			require.NoError(t, err)
			fresh, err := runOneStmt(opt, t, "create table fresh (id int primary key, "+tc.after+", "+tc.columns+")")
			require.NoError(t, err)
			src := created.GetDdl().GetCreateTable().TableDef
			for i, col := range src.Cols {
				col.ColId, col.Seqnum = uint64(i+1), uint32(i+1)
			}
			cc := opt.CurrentContext().(*MockCompilerContext)
			cc.tables["t"], cc.objects["t"] = src, &ObjectRef{ObjName: "t"}
			column, _, _ := strings.Cut(tc.after, " ")
			action := "change " + column + " " + tc.after
			if _, generated, ok := strings.Cut(tc.after, ", "); ok {
				action = "modify " + generated
			}
			alter, err := runOneStmt(opt, t, "alter table t "+action+", algorithm=copy")
			require.NoError(t, err)
			dst := alter.GetDdl().GetAlterTable().CopyTableDef
			spec := fresh.GetDdl().GetCreateTable().TableDef
			values := make([]string, 0, len(tc.want))
			for _, col := range dst.Cols {
				if col.GeneratedCol == nil {
					continue
				}
				expected := FindColumn(spec.Cols, col.Name).GeneratedCol
				require.Equal(t, expected, col.GeneratedCol, col.Name)
				// Evaluate the chain against the values generated so far.
				value, err := evalLegacyRow(t, dst, col.GeneratedCol.Expr, tc.row)
				require.NoError(t, err, col.Name)
				values = append(values, value)
				tc.row[col.Name] = value
			}
			require.Equal(t, tc.want, values)
		})
	}
}

func TestGeneratedKeywordOriginRecovery(t *testing.T) {
	mixed := strings.TrimSuffix(strings.Repeat("ifnull(`NULL`, NULL) + ", 5), " + ")
	for _, tc := range []struct{ expression, legacy, want, retype string }{
		{"`NULL`", "NULL", "`NULL`", ""},
		{"NULL", "null", "null", ""},
		{"ifnull(`NULL`, NULL)", "ifnull(NULL, null)", "ifnull(`NULL`, null)", ""},
		{"`SELECT`", "SELECT", "`select`", ""},
		{"`order`+1", "(order + 1)", "(`order` + 1)", ""},
		{"`MiX``ed Name`+`ORDER`", "", "(`MiX``ed Name` + `ORDER`)", ""},
		{"`order`+`select`", "(order + select)", "(`order` + `select`)", ""},
		{"if(`TRUE`, true, `FALSE`)", "if(TRUE, true, FALSE)", "if(`TRUE`, true, `FALSE`)", ""},
		{"`TRUE` NOT LIKE 'x%'", "TRUE not like 'x%'", "`TRUE` not like 'x%'", "`TRUE` `TRUE` varchar(16)"},
		{"`TRUE` NOT REGEXP '^x'", "TRUE not reg_match '^x'", "`TRUE` not regexp '^x'", "`TRUE` `TRUE` varchar(16)"},
		{"`TRUE` IN ('a')", "TRUE in ('a')", "(`TRUE` in ('a'))", "`TRUE` `TRUE` varchar(16)"},
		{"`NULL` NOT IN (1)", "NULL not in (1)", "`NULL` not in (1)", "`NULL` `NULL` bigint"},
		{mixed, strings.ReplaceAll(mixed, "`", ""), "", ""},
	} {
		t.Run(tc.expression, func(t *testing.T) {
			opt := NewMockOptimizer(true)
			create := "create table t (id int primary key, `NULL` int, `select` int, `order` int, `TRUE` int, `FALSE` int, `MiX``ed Name` int, g int as (" + tc.expression + ") stored)"
			if strings.HasPrefix(tc.retype, "`TRUE`") {
				create = strings.Replace(create, "`TRUE` int", "`TRUE` varchar(8)", 1)
			}
			p, err := runOneStmt(opt, t, create)
			require.NoError(t, err)
			def := p.GetDdl().GetCreateTable().TableDef
			col := FindColumn(def.Cols, "g")
			want := tc.want
			if want == "" {
				want = col.GeneratedCol.OriginString
				require.Equal(t, 5, strings.Count(want, "ifnull(`NULL`, null)"))
			} else if tc.legacy == "" {
				require.Equal(t, want, col.GeneratedCol.OriginString)
			}
			if tc.legacy != "" {
				col.GeneratedCol.OriginString = tc.legacy
			}
			// Resolution attaches the owning table to the declared types,
			// including after an upgrade from the released catalog.
			for _, catalogCol := range def.Cols {
				catalogCol.Typ.Table = "t"
			}
			require.NoError(t, visitPlanExprTree(col.GeneratedCol.Expr, func(expr *Expr) error {
				expr.Typ.NotNullable = !expr.Typ.NotNullable
				expr.Typ.CollationCoercibilitySet = false
				return nil
			}))
			gen, err := inheritGeneratedColumn(t.Context(), tree.InheritedGenerated(def)["g"], def.Cols)
			require.NoError(t, err)
			inheritedOrigin := want
			if tc.expression == "`TRUE` NOT REGEXP '^x'" {
				inheritedOrigin = tc.legacy
			}
			require.Equal(t, inheritedOrigin, gen.OriginString)

			cc := opt.CurrentContext().(*MockCompilerContext)
			for i, col := range def.Cols {
				col.ColId, col.Seqnum = uint64(i+1), uint32(i+1)
			}
			cc.tables["t"], cc.objects["t"] = def, &ObjectRef{ObjName: "t"}
			show, parsed, err := ConstructCreateTableSQL(cc, def, nil, false, nil)
			require.NoError(t, err)
			require.NotNil(t, parsed)
			defer parsed.Free()
			require.Contains(t, show, "AS ("+want+") STORED")
			hashSQL, err := ConstructCreateTableSQLForSchemaHash(def)
			require.NoError(t, err)
			require.Contains(t, hashSQL, "AS ("+col.GeneratedCol.OriginString+") STORED")

			copyPlan, err := runOneStmt(opt, t, "alter table t add v int first, algorithm=copy")
			require.NoError(t, err)
			alter := copyPlan.GetDdl().GetAlterTable()
			require.True(t, AlterCopyPreservedGeneratedColumns(alter, nil)["g"])

			if tc.retype != "" {
				retyped, err := runOneStmt(opt, t, "alter table t change "+tc.retype+", algorithm=copy")
				require.NoError(t, err)
				name, typ, _ := strings.Cut(tc.retype, " ")
				before := name + " int"
				if name == "`TRUE`" {
					before = name + " varchar(8)"
				}
				freshSQL := strings.Replace(create, before, typ, 1)
				fresh, err := runOneStmt(opt, t, freshSQL)
				require.NoError(t, err)
				target := retyped.GetDdl().GetAlterTable().CopyTableDef
				expected := fresh.GetDdl().GetCreateTable().TableDef
				require.True(t, generatedOriginExprEqual(t.Context(),
					FindColumn(expected.Cols, "g").GeneratedCol.Expr, FindColumn(target.Cols, "g").GeneratedCol.Expr))
			}
		})
	}
}

func TestGeneratedOriginFallbackAndCopy(t *testing.T) {
	for _, tc := range []struct {
		name, expression, legacy string
		want                     string
	}{
		{"1", "`1`", "1", "7"},
		{"a-b", "`a-b`", "a-b", "7"},
		{"interval", "`interval` + 1", "interval + 1", "8"},
		{"order", "`order`", "order +", "7"},
		{"ordinary", "ordinary", "1", "7"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opt := NewMockOptimizer(true)
			ident := "`" + tc.name + "`"
			created, err := runOneStmt(opt, t, "create table t (id int primary key, "+ident+" int, g int as ("+tc.expression+") stored)")
			require.NoError(t, err)
			def := created.GetDdl().GetCreateTable().TableDef
			for i, col := range def.Cols {
				col.ColId, col.Seqnum = uint64(i+1), uint32(i+1)
			}
			cc := opt.CurrentContext().(*MockCompilerContext)
			cc.tables["t"], cc.objects["t"] = def, &ObjectRef{ObjName: "t"}
			g := FindColumn(def.Cols, "g")
			retype := "alter table t change " + ident + " " + ident + " bigint"
			assertValue := func(p *pb.Plan) {
				t.Helper()
				dst := p.GetDdl().GetAlterTable().CopyTableDef
				value, err := evalLegacyRow(t, dst, FindColumn(dst.Cols, "g").GeneratedCol.Expr, map[string]string{tc.name: "7"})
				require.NoError(t, err)
				require.Equal(t, tc.want, value)
			}
			if tc.name == "1" || tc.name == "a-b" {
				require.Equal(t, ident, g.GeneratedCol.OriginString)
				fresh, err := runOneStmt(opt, t, retype+", algorithm=copy")
				require.NoError(t, err)
				assertValue(fresh)
			}

			g.GeneratedCol.OriginString = tc.legacy
			show, parsed, err := ConstructCreateTableSQL(cc, def, nil, false, nil)
			require.NoError(t, err)
			if parsed != nil {
				parsed.Free()
			}
			if tc.name == "order" || tc.name == "interval" {
				require.Nil(t, parsed)
			}
			require.Contains(t, show, "AS ("+tc.legacy+") STORED")
			if tc.name != "ordinary" {
				origin, verified := generatedColumnOrigin(t.Context(), g, def.Cols)
				require.False(t, verified)
				require.Equal(t, tc.legacy, origin)
			}

			copyPlan, err := runOneStmt(opt, t, "alter table t add v int first, algorithm=copy")
			require.NoError(t, err)
			require.True(t, AlterCopyPreservedGeneratedColumns(copyPlan.GetDdl().GetAlterTable(), nil)["g"])
			_, err = runOneStmt(opt, t, retype+", algorithm=copy")
			require.ErrorContains(t, err, "redefine it with MODIFY COLUMN")
			explicit, err := runOneStmt(opt, t, retype+", modify g int as ("+tc.expression+") stored, algorithm=copy")
			require.NoError(t, err)
			assertValue(explicit)
		})
	}
}

func TestGeneratedKeywordOriginKeepsContextualColumn(t *testing.T) {
	// ID is emitted as an identifier token. KEY_BLOCK_SIZE is a contextual
	// keyword that is also accepted as an unquoted column reference.
	for _, name := range []string{"id", "key_block_size", "status", "type", "value", "date", "time", "count", "user", "level", "comment", "year", "data", "text", "position", "$name"} {
		t.Run(name, func(t *testing.T) {
			opt := NewMockOptimizer(true)
			sql := "create table t (`" + name + "` int, g decimal(4,2) as (case when `" +
				name + "`=1 then cast(0x01 as decimal(4,2)) else cast(1 as decimal(4,2)) end) stored)"
			p, err := runOneStmt(opt, t, sql)
			require.NoError(t, err)
			def := p.GetDdl().GetCreateTable().TableDef
			col := FindColumn(def.Cols, "g")
			origin := "case when " + name + " = 1 then cast(0x01 as decimal(4, 2)) else cast(1 as decimal(4, 2)) end"
			require.Equal(t, origin, col.GeneratedCol.OriginString)
			// The stored typing can differ from the current binding.
			col.GeneratedCol.Expr.Typ.NotNullable = !col.GeneratedCol.Expr.Typ.NotNullable
			gen, err := inheritGeneratedColumn(t.Context(), tree.InheritedGenerated(def)["g"], def.Cols)
			require.NoError(t, err)
			require.Equal(t, origin, gen.OriginString)
			require.Equal(t, col.GeneratedCol.Expr, gen.Expr)
		})
	}
}

func TestGeneratedIdentifierQuotesFollowMySQLParser(t *testing.T) {
	for _, name := range []string{"café", "列"} {
		ref := tree.NewUnresolvedColName(name)
		_, err := mysql.ParseOne(t.Context(), "select "+name, 1)
		require.Error(t, err)
		require.Equal(t, "`"+name+"`", formatGeneratedColumnExpr(ref))
	}
	for _, tc := range []struct {
		name, want string
	}{
		{"$x$", "`$x$`"},
		{"$tag$x$tag$", "`$tag$x$tag$`"},
		{"$a$b", "`$a$b`"},
		{"_utf8mb4", "`_utf8mb4`"},
		{"$name", "$name"},
		{"_id", "_id"},
	} {
		require.False(t, isPlainGeneratedIdentifier(tc.name), tc.name)
		require.Equal(t, tc.want, formatGeneratedColumnExpr(tree.NewUnresolvedColName(tc.name)))
	}
}

func TestGeneratedColumnShowReplayAndCopy(t *testing.T) {
	for _, tc := range []struct {
		name, inputs, fields, retype, widened string
		origins, replay, values               []string
		row                                   map[string]string
	}{
		{
			"leading dollar and underscore",
			"`$x$` varchar(2), `$tag$x$tag$` varchar(2), `$name` int, `_utf8mb4` int, `_id` int",
			"g varchar(4) as (concat(`$x$`, `$tag$x$tag$`)) stored, h bigint as (`$name` + `_utf8mb4` + `_id`) stored",
			"change `$name` `$name` bigint, change `_utf8mb4` `_utf8mb4` bigint, change `_id` `_id` bigint",
			"`$x$` varchar(2), `$tag$x$tag$` varchar(2), `$name` bigint, `_utf8mb4` bigint, `_id` bigint",
			[]string{"concat(`$x$`, `$tag$x$tag$`)", "($name + `_utf8mb4` + _id)"},
			[]string{"concat(`$x$`, `$tag$x$tag$`)", "($name + `_utf8mb4` + _id)"},
			[]string{"ab", "23"},
			map[string]string{"$x$": "a", "$tag$x$tag$": "b", "$name": "5", "_utf8mb4": "7", "_id": "11"},
		},
		{
			"ordinary regexp",
			"s varchar(20)", "g bool as (s regexp '^x') stored, h bool as (s not regexp '^x') stored",
			"change s s varchar(40)", "s varchar(40)",
			[]string{"(s reg_match '^x')", "s not reg_match '^x'"},
			[]string{"(s regexp '^x')", "s not regexp '^x'"},
			[]string{"true", "false"}, map[string]string{"s": "xyz"},
		},
		{
			"column named reg_match",
			"reg_match int", "g int as (reg_match + 1) stored",
			"change reg_match reg_match bigint", "reg_match bigint",
			[]string{"(reg_match + 1)"}, []string{"(reg_match + 1)"},
			[]string{"8"}, map[string]string{"reg_match": "7"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opt := NewMockOptimizer(true)
			create := func(sql string) *TableDef {
				t.Helper()
				p, err := runOneStmt(opt, t, sql)
				require.NoError(t, err)
				return p.GetDdl().GetCreateTable().TableDef
			}
			src := create("create table t (id int primary key, " + tc.inputs + ", " + tc.fields + ")")
			for i, col := range src.Cols {
				col.ColId, col.Seqnum = uint64(i+1), uint32(i+1)
			}
			cc := opt.CurrentContext().(*MockCompilerContext)
			cc.tables["t"], cc.objects["t"] = src, &ObjectRef{ObjName: "t"}
			showSQL, showStmt, err := ConstructCreateTableSQL(cc, src, nil, false, nil)
			require.NoError(t, err)
			require.NotNil(t, showStmt)
			showStmt.Free()
			replayed := create(showSQL)
			hashSQL, err := ConstructCreateTableSQLForSchemaHash(src)
			require.NoError(t, err)
			altered, err := runOneStmt(opt, t, "alter table t "+tc.retype+", algorithm=copy")
			require.NoError(t, err)
			copyPlan := altered.GetDdl().GetAlterTable()
			copied := copyPlan.CopyTableDef
			tmpStmt, err := mysql.ParseOne(t.Context(), copyPlan.CreateTmpTableSql, 1)
			require.NoError(t, err)
			defer tmpStmt.Free()
			tmpCreate := tmpStmt.(*tree.CreateTable)
			tmpCreate.InheritedGenerated = tree.InheritedGeneratedForReplay(copied)
			createdCopy, err := BuildPlan(cc, tmpCreate, false)
			require.NoError(t, err)
			materialized := createdCopy.GetDdl().GetCreateTable().GetTableDef()
			fresh := create("create table fresh (id int primary key, " + tc.widened + ", " + tc.fields + ")")

			for i, origin := range tc.origins {
				name := []string{"g", "h"}[i]
				col := FindColumn(src.Cols, name)
				require.Equal(t, origin, col.GeneratedCol.OriginString)
				require.Contains(t, hashSQL, "AS ("+origin+") STORED")
				require.Contains(t, showSQL, "AS ("+tc.replay[i]+") STORED")
				require.Equal(t, col.GeneratedCol, FindColumn(replayed.Cols, name).GeneratedCol)
				expected := FindColumn(fresh.Cols, name).GeneratedCol
				require.Equal(t, expected, FindColumn(copied.Cols, name).GeneratedCol)
				require.Equal(t, expected.OriginString, FindColumn(materialized.Cols, name).GeneratedCol.OriginString)
				for _, def := range []*TableDef{src, replayed, materialized} {
					value, err := evalLegacyRow(t, def, FindColumn(def.Cols, name).GeneratedCol.Expr, tc.row)
					require.NoError(t, err)
					require.Equal(t, tc.values[i], value)
				}
			}
		})
	}
}

func TestInplaceModifyColumnPositionKeepsUniqueSlots(t *testing.T) {
	for _, tc := range []struct {
		columns, position string
		want              int
	}{
		{"v varchar(10), id int primary key", "first", 0},
		{"id int primary key, v varchar(10)", "after id", 1},
	} {
		t.Run(tc.position, func(t *testing.T) {
			opt := NewMockOptimizer(true)
			p, err := runOneStmt(opt, t, "create table t ("+tc.columns+")")
			require.NoError(t, err)
			src := p.GetDdl().GetCreateTable().TableDef
			for i, col := range src.Cols {
				col.ColId, col.Seqnum = uint64(i+1), uint32(i+1)
			}
			cc := opt.CurrentContext().(*MockCompilerContext)
			cc.tables["t"] = src
			cc.objects["t"] = &ObjectRef{ObjName: "t"}
			p, err = runOneStmt(opt, t, "alter table t modify column v varchar(20) "+tc.position+", algorithm=inplace")
			require.NoError(t, err)
			cols := p.GetDdl().GetAlterTable().CopyTableDef.Cols
			require.Len(t, cols, len(src.Cols))
			require.Equal(t, "v", cols[tc.want].Name)
			require.EqualValues(t, 20, cols[tc.want].Typ.Width)
			names, ids, seqnums := make(map[string]bool), make(map[uint64]bool), make(map[uint32]bool)
			for _, col := range cols {
				require.False(t, names[col.Name])
				require.False(t, ids[col.ColId])
				require.False(t, seqnums[col.Seqnum])
				names[col.Name], ids[col.ColId], seqnums[col.Seqnum] = true, true, true
				original := FindColumn(src.Cols, col.Name)
				require.NotNil(t, original)
				require.Equal(t, original.ColId, col.ColId)
				require.Equal(t, original.Seqnum, col.Seqnum)
			}
		})
	}
}

func TestCatalogCreateForeignKeyColumnsUsesDeclaredOrder(t *testing.T) {
	def := &TableDef{
		Cols: []*ColDef{{Name: "id"}, {Name: "pid1"}, {Name: "pid2"}},
		Fkeys: []*pb.ForeignKeyDef{
			{Name: "single", Cols: []uint64{0}},
			{Name: "composite", Cols: []uint64{0, 0}, ForeignCols: []uint64{41, 42}},
		},
	}
	render, err := catalogCreateForeignKeyColumns(t.Context(), def, []*pb.FkColName{
		{Cols: []string{"pid1"}}, {Cols: []string{"pid2", "pid1"}},
	})
	require.NoError(t, err)
	require.Equal(t, []uint64{1}, render.Fkeys[0].Cols)
	require.Equal(t, []uint64{2, 1}, render.Fkeys[1].Cols)
	require.Equal(t, []uint64{41, 42}, render.Fkeys[1].ForeignCols)
	require.Equal(t, []uint64{0, 0}, def.Fkeys[1].Cols)
	require.Zero(t, def.Cols[2].ColId)
}

func TestAlterCopyGeneratedSpecialDisplayDomain(t *testing.T) {
	for _, kind := range []string{"enum", "set"} {
		t.Run(kind, func(t *testing.T) {
			opt := NewMockOptimizer(true)
			p, err := runOneStmt(opt, t, "create table t (id int primary key, v "+kind+"('red','blue'), g varchar(12) as (v) stored, g2 varchar(13) as (concat(g,'!')) stored)")
			require.NoError(t, err)
			src := p.GetDdl().GetCreateTable().TableDef
			for i, col := range src.Cols {
				col.ColId, col.Seqnum = uint64(i+1), uint32(i+1)
			}
			cc := opt.CurrentContext().(*MockCompilerContext)
			cc.tables["t"] = src
			cc.objects["t"] = &ObjectRef{ObjName: "t"}
			p, err = runOneStmt(opt, t, "alter table t change v v "+kind+"('blue','red'), algorithm=copy")
			require.NoError(t, err)
			alter := p.GetDdl().GetAlterTable()
			target := alter.CopyTableDef
			var got *Expr
			require.NoError(t, visitPlanExprTree(FindColumn(target.Cols, "g").GeneratedCol.Expr, func(expr *Expr) error {
				if validMySQLSpecialDisplayCall(expr.GetF()) {
					got = expr
				}
				return nil
			}))
			require.NotNil(t, got)
			require.Equal(t, FindColumn(target.Cols, "v").Typ.Enumvalues, got.GetF().Args[0].GetLit().GetSval())
			require.NotEqual(t, FindColumn(src.Cols, "v").Typ.Enumvalues, got.GetF().Args[0].GetLit().GetSval())
			preserved := AlterCopyPreservedGeneratedColumns(alter, nil)
			require.False(t, preserved["g"])
			require.False(t, preserved["g2"])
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
	require.Equal(t, "(d + 1)", FindColumn(copy.CopyTableDef.Cols, "h").GeneratedCol.OriginString)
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
