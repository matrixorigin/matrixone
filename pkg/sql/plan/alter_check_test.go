// Copyright 2021 - 2022 Matrix Origin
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
	"slices"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestAlterCheckEnforcement(t *testing.T) {
	mock := NewMockOptimizer(false)
	build := func(sql string) (*plan.Plan, error) {
		t.Helper()
		stmt, err := mysql.ParseOne(t.Context(), sql, 1)
		require.NoError(t, err)
		defer stmt.Free()
		return BuildPlan(mock.CurrentContext(), stmt, false)
	}
	src, err := build("create table source_t(a int primary key, b int, constraint qty check (b >= 0), constraint cap check (b <= 10))")
	require.NoError(t, err)
	source := src.GetDdl().GetCreateTable().GetTableDef()
	source.TblId = 715
	mock.ctxt.objects["source_t"] = &plan.ObjectRef{SchemaName: "tpch", ObjName: "source_t", Obj: int64(source.TblId)}
	mock.ctxt.tables["source_t"] = source
	for _, hint := range []string{"", ", algorithm=inplace"} {
		disabled, err := build("alter table source_t alter check QTY not enforced" + hint)
		require.NoError(t, err)
		alter := disabled.GetDdl().GetAlterTable()
		require.Equal(t, plan.AlterTable_INPLACE, alter.AlgorithmType)
		require.Nil(t, alter.CopyTableDef)
		require.Empty(t, alter.InsertTmpDataSql)
		require.Equal(t, "qty", alter.Actions[0].GetDisableCheck())
		require.Len(t, source.EnforcedChecks(), 2)
		data, err := DeepCopyPlan(disabled).Marshal()
		require.NoError(t, err)
		var restored plan.Plan
		require.NoError(t, restored.Unmarshal(data))
		require.Equal(t, "qty", restored.GetDdl().GetAlterTable().Actions[0].GetDisableCheck())
	}
	forced, err := build("alter table source_t alter check qty not enforced, algorithm=copy")
	require.NoError(t, err)
	alter := forced.GetDdl().GetAlterTable()
	require.Equal(t, plan.AlterTable_COPY, alter.AlgorithmType)
	require.Len(t, alter.CopyTableDef.Checks, 2)
	require.Len(t, alter.CopyTableDef.EnforcedChecks(), 1)
	require.Equal(t, "cap", alter.CopyTableDef.EnforcedChecks()[0].Name)
	require.Contains(t, alter.CreateTmpTableSql, " NOT ENFORCED")
	require.Contains(t, alter.InsertTmpDataSql, "SELECT")

	copyDef := DeepCopyTableDef(alter.CopyTableDef, true)
	copyDef.Name = source.Name
	mock.ctxt.tables["source_t"] = copyDef
	enabled, err := build("alter table source_t alter constraint qty enforced")
	require.NoError(t, err)
	reenable := enabled.GetDdl().GetAlterTable()
	require.Equal(t, plan.AlterTable_COPY, reenable.AlgorithmType)
	require.Contains(t, reenable.InsertTmpDataSql, "SELECT")
	require.Len(t, reenable.CopyTableDef.EnforcedChecks(), 2)
	require.NotContains(t, reenable.CreateTmpTableSql, " NOT ENFORCED")
	require.Len(t, copyDef.EnforcedChecks(), 1, "the source must survive failed validation")

	_, err = build("alter table source_t alter check missing not enforced")
	require.ErrorContains(t, err, "missing")
	require.Equal(t, moerr.ER_CHECK_CONSTRAINT_NOT_FOUND, err.(*moerr.Error).MySQLCode())
	_, err = build("alter table source_t alter check qty enforced, algorithm=inplace")
	require.Error(t, err)
	like, err := build("create table like_t like source_t")
	require.NoError(t, err)
	clone := like.GetDdl().GetCreateTable().GetTableDef()
	require.Len(t, clone.Checks, 2)
	require.Equal(t, []string{"qty"}, clone.NotEnforcedChecks())
	clone.SetCheckEnforced("qty", true)
	require.NotEmpty(t, copyDef.NotEnforcedChecks())
}

func TestRecoverLegacyDisabledChecks(t *testing.T) {
	for _, ddl := range []string{
		"create table source_t(a int, constraint qty check (a > 0) not enforced)",
		"create table source_t(a int check (a > 0) not enforced)",
	} {
		mock := NewMockOptimizer(false)
		stmt, err := mysql.ParseOne(t.Context(), "create table source_t(a int)", 1)
		require.NoError(t, err)
		built, err := BuildPlan(mock.CurrentContext(), stmt, false)
		stmt.Free()
		require.NoError(t, err)
		source := built.GetDdl().GetCreateTable().GetTableDef()
		source.Createsql = ddl
		require.NoError(t, RecoverLegacyChecks(mock.CurrentContext(), source))
		require.Len(t, source.Checks, 1)
		require.Empty(t, source.EnforcedChecks())
		require.Len(t, source.NotEnforcedChecks(), 1)
	}
}

func TestRecoverLegacyChecksIgnoresForeignKeysAndUnrelatedColumns(t *testing.T) {
	mock := NewMockOptimizer(false)
	const ddl = "create table fk_foreign_key_checks4.child (b int, other int, " +
		"constraint fk_check foreign key (b) references fk_foreign_key_checks4.parent (a))"
	source := &plan.TableDef{
		Name:      "child",
		Createsql: ddl,
		Cols:      []*plan.ColDef{{Name: "bcopy"}, {Name: "other", Typ: plan.Type{Id: int32(types.T_int32)}}},
	}
	for _, sql := range []string{ddl, "create table child clone /* CHECK (b > 0) */"} {
		source.Createsql = sql
		require.NoError(t, RecoverLegacyChecks(mock.CurrentContext(), source))
		require.Empty(t, source.Checks)
	}

	// Recovery still binds a real inline CHECK with an unrelated historical
	// column name. A missing column bearing the CHECK remains an error.
	source.Createsql = "create table child (b int, other int check (other > 0))"
	require.NoError(t, RecoverLegacyChecks(mock.CurrentContext(), source))
	require.Len(t, source.Checks, 1)
	source.Checks = nil
	source.Createsql = "create table child (b int check (b > 0), other int)"
	require.ErrorContains(t, RecoverLegacyChecks(mock.CurrentContext(), source), "legacy CHECK column 'b' does not exist")
}

func TestAlterCopyPreservesBoundCheckAndGenerated(t *testing.T) {
	mock := NewMockOptimizer(false)
	parse := func(t *testing.T, sql string) tree.Statement {
		t.Helper()
		stmt, err := mysql.ParseOne(t.Context(), sql, 1)
		require.NoError(t, err)
		t.Cleanup(stmt.Free)
		return stmt
	}
	build := func(t *testing.T, stmt tree.Statement) *plan.Plan {
		t.Helper()
		p, err := BuildPlan(mock.CurrentContext(), stmt, false)
		require.NoError(t, err)
		return p
	}
	const prefix = "left(hex(compress(s)), 10)"
	const legacyCheck = "constraint legacy_ck check (" + prefix + " = '2800000072')"
	source := build(t, parse(t, "create table source_t(id int primary key, drop_me int, move_me int, s varchar(64), g varchar(10) as ("+
		prefix+") stored, "+legacyCheck+")")).GetDdl().GetCreateTable().GetTableDef()
	source.TblId = 716
	source.SetCheckEnforced("legacy_ck", false)
	mock.ctxt.objects["source_t"] = &plan.ObjectRef{SchemaName: "tpch", ObjName: "source_t", Obj: int64(source.TblId)}
	mock.ctxt.tables["source_t"] = source

	inspect := func(t *testing.T, expr *plan.Expr, slot, col int32, makeLegacy bool) {
		t.Helper()
		compress, refs := 0, 0
		require.NoError(t, visitPlanExprTree(expr, func(node *plan.Expr) error {
			if f := node.GetF().GetFunc(); f.GetObjName() == "compress" {
				require.Equal(t, function.EncodeOverloadID(387, slot), f.Obj)
				compress++
				if makeLegacy {
					f.Obj = function.EncodeOverloadID(387, 0)
				}
			}
			if ref := node.GetCol(); ref != nil {
				require.Equal(t, col, ref.ColPos)
				refs++
			}
			return nil
		}))
		require.Equal(t, 1, compress)
		require.Equal(t, 1, refs)
	}
	inspect(t, source.Checks[0].Check, 4, 3, true)
	inspect(t, source.Cols[4].GeneratedCol.Expr, 4, 3, true)

	for _, tc := range []struct {
		alter string
		pos   int32
	}{
		{"alter check legacy_ck enforced", 3},
		{"drop column drop_me, add column padding int first, modify column move_me int after g, alter check legacy_ck enforced", 2},
	} {
		alter := build(t, parse(t, "alter table source_t "+tc.alter+", algorithm=copy")).GetDdl().GetAlterTable()
		stmt := parse(t, alter.CreateTmpTableSql).(*tree.CreateTable)
		stmt.InheritedChecks = tree.InheritedChecks(alter.CopyTableDef)
		stmt.InheritedGenerated = tree.InheritedGenerated(alter.CopyTableDef)
		target := build(t, stmt).GetDdl().GetCreateTable().GetTableDef()
		require.Len(t, target.EnforcedChecks(), 1)
		check := target.Checks[0].Check
		inspect(t, check, 0, tc.pos, false)
		inspect(t, target.Cols[tc.pos+1].GeneratedCol.Expr, 0, tc.pos, false)

		proc := testutil.NewProcess(t)
		defer proc.Free()
		row := batch.NewWithSize(len(target.Cols))
		vec, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"), 1, proc.Mp())
		require.NoError(t, err)
		defer vec.Free(proc.Mp())
		row.Vecs[tc.pos] = vec
		row.SetRowCount(1)
		eval, err := colexec.NewExpressionExecutor(proc, check)
		require.NoError(t, err)
		defer eval.Free()
		result, err := eval.Eval(proc, []*batch.Batch{row}, nil)
		require.NoError(t, err)
		require.False(t, result.IsNull(0))
		require.Equal(t, []bool{true}, vector.MustFixedColNoTypeCheck[bool](result))
	}
	inspect(t, source.Checks[0].Check, 0, 3, false)
	inspect(t, source.Cols[4].GeneratedCol.Expr, 0, 3, false)
	require.Empty(t, source.EnforcedChecks())

	for _, tc := range []struct {
		name, sql string
		want      int32
	}{
		{"new check", "create table t(s varchar(64), constraint new_ck check (" + prefix + " = '2800000078'))", 4},
		{"changed check", "create table t(s varchar(64), constraint legacy_ck check (" + prefix + " = '2800000078'))", 4},
		{"changed input type", "create table t(s varchar(32), g varchar(10) as (" + prefix + ") stored, " + legacyCheck + ")", 4},
		{"normalized SQL", "create table t(s varchar(64), g varchar(10) as ( LEFT( HEX( COMPRESS(S)),10) ) stored, " +
			"constraint LEGACY_CK check ( LEFT( HEX( COMPRESS(S)),10) = '2800000072' ))", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt := parse(t, tc.sql).(*tree.CreateTable)
			stmt.InheritedChecks = tree.InheritedChecks(source)
			stmt.InheritedGenerated = tree.InheritedGenerated(source)
			def := build(t, stmt).GetDdl().GetCreateTable().GetTableDef()
			inspect(t, def.Checks[0].Check, tc.want, 0, false)
			if expr := def.Cols[1].GetGeneratedCol().GetExpr(); expr != nil {
				inspect(t, expr, tc.want, 0, false)
			}
		})
	}
}

func TestAlterCopyRenamePreservesLegacyGenerated(t *testing.T) {
	mock := NewMockOptimizer(false)
	build := func(stmt tree.Statement) *plan.Plan {
		t.Helper()
		built, err := BuildPlan(mock.CurrentContext(), stmt, false)
		require.NoError(t, err)
		return built
	}
	parse := func(sql string) tree.Statement {
		t.Helper()
		stmt, err := mysql.ParseOne(t.Context(), sql, 1)
		require.NoError(t, err)
		t.Cleanup(stmt.Free)
		return stmt
	}
	const ddl = "create table source_t(id int primary key, s varchar(64), g varchar(10) as (left(hex(compress(s)), 10)) stored)"
	source := build(parse(ddl)).GetDdl().GetCreateTable().GetTableDef()
	source.TblId = 717
	for i, col := range source.Cols {
		col.ColId = uint64(i + 1)
	}
	mock.ctxt.objects["source_t"] = &plan.ObjectRef{SchemaName: "tpch", ObjName: "source_t", Obj: int64(source.TblId)}
	mock.ctxt.tables["source_t"] = source

	compression := func(expr *plan.Expr, slot int32) *plan.ObjectRef {
		t.Helper()
		var fn *plan.ObjectRef
		require.NoError(t, visitPlanExprTree(expr, func(node *plan.Expr) error {
			if f := node.GetF().GetFunc(); f.GetObjName() == "compress" {
				require.Nil(t, fn)
				require.Equal(t, function.EncodeOverloadID(387, slot), f.Obj)
				fn = f
				require.Equal(t, []int32{1}, collectRefColPos(node))
			}
			return nil
		}))
		require.NotNil(t, fn)
		return fn
	}
	compression(source.Cols[2].GeneratedCol.Expr, 4).Obj = function.EncodeOverloadID(387, 0)
	alter := build(parse("alter table source_t rename column g to h, algorithm=copy")).GetDdl().GetAlterTable()
	require.Contains(t, alter.InsertTmpDataSql, "SELECT `id`, `s`, `g`")
	stmt := parse(alter.CreateTmpTableSql).(*tree.CreateTable)
	stmt.InheritedGenerated = tree.InheritedGenerated(alter.CopyTableDef)
	target := build(stmt).GetDdl().GetCreateTable().GetTableDef()
	expr := FindColumn(target.Cols, "h").GeneratedCol.Expr
	compression(expr, 0)

	proc := testutil.NewProcess(t)
	defer proc.Free()
	vec, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"), 1, proc.Mp())
	require.NoError(t, err)
	defer vec.Free(proc.Mp())
	row := batch.NewWithSize(len(target.Cols))
	row.Vecs[1] = vec
	row.SetRowCount(1)
	eval, err := colexec.NewExpressionExecutor(proc, expr)
	require.NoError(t, err)
	defer eval.Free()
	result, err := eval.Eval(proc, []*batch.Batch{row}, nil)
	require.NoError(t, err)
	require.Equal(t, "2800000072", string(result.GetBytesAt(0)))

	_, err = BuildPlan(mock.CurrentContext(), parse("alter table source_t rename column s to payload, algorithm=copy"), false)
	require.ErrorContains(t, err, "generated column 'g' depends on it")

	retyped := build(parse("alter table source_t change s s varchar(32), algorithm=copy")).GetDdl().GetAlterTable()
	compression(FindColumn(retyped.CopyTableDef.Cols, "g").GeneratedCol.Expr, 4)
	compression(source.Cols[2].GeneratedCol.Expr, 0)
}

func TestAlterCheckColumnIdentity(t *testing.T) {
	const ddl = "CREATE TABLE checked_identity (id INT PRIMARY KEY, x INT, spare INT, CONSTRAINT ck_x CHECK (x > 0))"
	for _, sqlOnly := range []bool{false, true} {
		name := "bound"
		if sqlOnly {
			name = "SQL only"
		}
		t.Run(name, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			source, err := buildTestCreateTableStmt(mock, ddl)
			require.NoError(t, err)
			source.TblId = 819
			if sqlOnly {
				source.Createsql = ddl
				source.Checks = nil
			}
			mock.ctxt.objects[source.Name] = &plan.ObjectRef{SchemaName: "tpch", ObjName: source.Name, Obj: int64(source.TblId)}
			mock.ctxt.tables[source.Name] = source
			for _, clause := range []string{
				"RENAME COLUMN x TO renamed, ALGORITHM=INPLACE",
				"RENAME COLUMN x TO renamed, ADD COLUMN x INT, ALGORITHM=COPY",
				"CHANGE COLUMN x renamed INT, ADD COLUMN x INT, ALGORITHM=COPY",
				"DROP COLUMN x, ADD COLUMN x INT, ALGORITHM=COPY",
			} {
				_, err := buildSingleStmt(mock, t, "ALTER TABLE checked_identity "+clause)
				require.ErrorContains(t, err, "CHECK constraint 'ck_x' depends on it")
			}
			_, err = buildSingleStmt(mock, t, "ALTER TABLE checked_identity RENAME COLUMN spare TO kept, ALGORITHM=INPLACE")
			require.NoError(t, err)
			require.Equal(t, sqlOnly, len(source.Checks) == 0)
		})
	}
}

func TestAlterCopyRedefinesBoundGenerated(t *testing.T) {
	const generation = "LEFT(HEX(COMPRESS(s)), 10)"
	mock := NewMockOptimizer(false)
	source, err := buildTestCreateTableStmt(mock,
		"CREATE TABLE redefine_generated (id INT PRIMARY KEY, g VARCHAR(10) AS ("+generation+") STORED, s VARCHAR(64))")
	require.NoError(t, err)
	source.TblId = 820
	mock.ctxt.objects[source.Name] = &plan.ObjectRef{SchemaName: "tpch", ObjName: source.Name, Obj: int64(source.TblId)}
	mock.ctxt.tables[source.Name] = source

	compress := func(expr *plan.Expr) *plan.ObjectRef {
		t.Helper()
		var found *plan.ObjectRef
		require.NoError(t, visitPlanExprTree(expr, func(node *plan.Expr) error {
			if f := node.GetF().GetFunc(); f.GetObjName() == "compress" {
				found = f
			}
			return nil
		}))
		require.NotNil(t, found)
		return found
	}
	store := FindColumn(source.Cols, "g").GeneratedCol.Expr
	legacy := function.EncodeOverloadID(387, 0)
	fresh := function.EncodeOverloadID(387, 4)
	require.Equal(t, fresh, compress(store).Obj)
	compress(store).Obj = legacy

	p, err := buildSingleStmt(mock, t, "ALTER TABLE redefine_generated MODIFY COLUMN g VARCHAR(10) AS ("+
		generation+") STORED AFTER s, ALGORITHM=COPY")
	require.NoError(t, err)
	alter := p.GetDdl().GetAlterTable()
	require.Contains(t, alter.InsertTmpDataSql, "SELECT `id`, `s`")
	require.NotContains(t, alter.InsertTmpDataSql, "`g`")
	stmt, err := mysql.ParseOne(t.Context(), alter.CreateTmpTableSql, 1)
	require.NoError(t, err)
	defer stmt.Free()
	create := stmt.(*tree.CreateTable)
	create.InheritedGenerated = tree.InheritedGenerated(alter.CopyTableDef)
	replay, err := BuildPlan(mock.CurrentContext(), create, false)
	require.NoError(t, err)
	target := replay.GetDdl().GetCreateTable().GetTableDef()
	expr := FindColumn(target.Cols, "g").GeneratedCol.Expr
	require.Equal(t, []int32{1}, collectRefColPos(expr))
	require.Equal(t, fresh, compress(expr).Obj)
	require.Equal(t, legacy, compress(store).Obj)
}

func TestAlterCopyAddColumnInlineCheck(t *testing.T) {
	for _, tc := range []struct {
		name, constraint, checkName, enforcement string
		enforced                                 bool
	}{
		{"unnamed", "", "__mo_chk_1", "", true},
		{"enforced", " constraint ck_s", "ck_s", " enforced first", true},
		{"not_enforced", " constraint ck_s", "ck_s", " not enforced", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			build := func(sql string) *plan.Plan {
				t.Helper()
				built, err := buildSingleStmt(mock, t, sql)
				require.NoError(t, err)
				return built
			}
			source := build("create table source_t(id int primary key)").GetDdl().GetCreateTable().GetTableDef()
			source.TblId = 718
			source.Cols = append(source.Cols, &ColDef{ColId: 1, Name: catalog.Row_ID, Hidden: true})
			mock.ctxt.objects["source_t"] = &plan.ObjectRef{SchemaName: "tpch", ObjName: "source_t", Obj: int64(source.TblId)}
			mock.ctxt.tables["source_t"] = source

			alter := build("alter table source_t add column s varchar(64)" + tc.constraint + " check (compress(s) is null)" +
				tc.enforcement + ", algorithm=copy").GetDdl().GetAlterTable()
			require.Len(t, alter.CopyTableDef.Checks, 1)
			require.Equal(t, tc.enforced, alter.CopyTableDef.CheckEnforced(tc.checkName))
			require.Contains(t, alter.CreateTmpTableSql, "CONSTRAINT `"+tc.checkName+"` CHECK")
			target := build(alter.CreateTmpTableSql).GetDdl().GetCreateTable().GetTableDef()
			require.Len(t, target.Checks, 1)
			require.Equal(t, tc.enforced, target.CheckEnforced(tc.checkName))
			check := target.Checks[0].Check
			var compressCalls int
			require.NoError(t, visitPlanExprTree(check, func(node *plan.Expr) error {
				if f := node.GetF().GetFunc(); f.GetObjName() == "compress" {
					compressCalls++
					require.Equal(t, function.EncodeOverloadID(387, 4), f.Obj)
				}
				return nil
			}))
			require.Equal(t, 1, compressCalls)
			pos := slices.IndexFunc(target.Cols, func(col *ColDef) bool { return col.Name == "s" })
			require.GreaterOrEqual(t, pos, 0)
			require.Equal(t, []int32{int32(pos)}, collectRefColPos(check))

			builder := NewQueryBuilder(plan.Query_INSERT, mock.CurrentContext(), false, true)
			projection := make([]*plan.Expr, len(target.Cols))
			projection[pos] = &plan.Expr{
				Typ: target.Cols[pos].Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: int32(pos)}},
			}
			assertions, err := buildCheckConstraintExprs(builder, target, projection, false)
			require.NoError(t, err)
			if !tc.enforced {
				require.Empty(t, assertions)
				return
			}
			require.Len(t, assertions, 1)
			proc := testutil.NewProcess(t)
			defer proc.Free()
			eval, err := colexec.NewExpressionExecutor(proc, assertions[0])
			require.NoError(t, err)
			defer eval.Free()
			row := batch.NewWithSize(len(target.Cols))
			row.SetRowCount(1)
			null := vector.NewConstNull(types.T_varchar.ToType(), 1, proc.Mp())
			defer null.Free(proc.Mp())
			row.Vecs[pos] = null
			_, err = eval.Eval(proc, []*batch.Batch{row}, nil)
			require.NoError(t, err)
			value, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte("invalid"), 1, proc.Mp())
			require.NoError(t, err)
			defer value.Free(proc.Mp())
			row.Vecs[pos] = value
			_, err = eval.Eval(proc, []*batch.Batch{row}, nil)
			require.ErrorContains(t, err, "Check constraint '"+tc.checkName+"' is violated")
		})
	}
}

func TestAlterCopyChangeDependencies(t *testing.T) {
	for _, tc := range []struct {
		source, alter string
		refPos        int32
	}{
		{"x int, y int, g int as (x+1) stored", "change column x x int after y", 1},
		{"e enum('a','b'), g varchar(8) as (e) stored", "change column e e enum('b','a')", 0},
	} {
		t.Run(tc.alter, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			source, err := buildTestCreateTableStmt(mock, "create table dependency_t ("+tc.source+")")
			require.NoError(t, err)
			mock.ctxt.tables[source.Name] = source
			mock.ctxt.objects[source.Name] = &plan.ObjectRef{SchemaName: "tpch", ObjName: source.Name}
			built, err := buildSingleStmt(mock, t, "alter table dependency_t "+tc.alter+", algorithm=copy")
			require.NoError(t, err)
			target := built.GetDdl().GetAlterTable().CopyTableDef
			expr := FindColumn(target.Cols, "g").GeneratedCol.Expr
			require.Equal(t, []int32{tc.refPos}, collectRefColPos(expr))
			require.NoError(t, visitPlanExprTree(expr, func(node *plan.Expr) error {
				if node.GetCol() != nil {
					require.Equal(t, target.Cols[tc.refPos].Typ.Enumvalues, node.Typ.Enumvalues)
				}
				return nil
			}))
		})
	}
}

func TestAlterCopyRejectsInlineCheckNameReuse(t *testing.T) {
	for _, update := range []string{"rename column x to y", "change column x y int", "drop column x"} {
		t.Run(update, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			source, err := buildTestCreateTableStmt(mock, "create table identity_t (id int primary key)")
			require.NoError(t, err)
			mock.ctxt.tables[source.Name] = source
			mock.ctxt.objects[source.Name] = &plan.ObjectRef{SchemaName: "tpch", ObjName: source.Name}

			_, err = buildSingleStmt(mock, t, "alter table identity_t add column x int constraint pos check (x>0), "+
				update+", add column x int, algorithm=copy")
			require.ErrorContains(t, err, "CHECK constraint 'pos' depends on it")
		})
	}
}

func TestDDLReplayFindsLegacyInlineAndQuotedChecks(t *testing.T) {
	for _, tc := range []struct {
		ddl, name string
		sqlOnly   bool
	}{
		{"create table replay_t (v int constraint positive check (v > 0))", "positive", true},
		{"create table replay_t (v varchar(64), constraint `a'b` check (left(hex(compress(v)),10)='2800000072'))", "a'b", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			source, err := buildTestCreateTableStmt(mock, tc.ddl)
			require.NoError(t, err)
			require.Len(t, source.Checks, 1)
			source.Createsql = tc.ddl
			mock.ctxt.tables[source.Name] = source
			mock.ctxt.objects[source.Name] = &plan.ObjectRef{SchemaName: "tpch", ObjName: source.Name}
			build := func(sql string) *plan.TableDef {
				t.Helper()
				stmt, err := mysql.ParseOne(t.Context(), sql, 1)
				require.NoError(t, err)
				defer stmt.Free()
				create := stmt.(*tree.CreateTable)
				create.InheritedChecks = tree.InheritedChecks(source)
				p, err := BuildPlan(mock.CurrentContext(), create, false)
				require.NoError(t, err)
				return p.GetDdl().GetCreateTable().TableDef
			}
			want := source.Checks[0].Check
			if tc.sqlOnly {
				source.Checks = nil
			} else {
				require.NoError(t, visitPlanExprTree(want, func(node *plan.Expr) error {
					if f := node.GetF().GetFunc(); f.GetObjName() == "compress" {
						f.Obj = function.EncodeOverloadID(387, 0)
					}
					return nil
				}))
			}
			// TRUNCATE renders SHOW CREATE before recreating the table.
			ddl, stmt, err := ConstructCreateTableSQL(mock.CurrentContext(), source, nil, false, nil)
			require.NoError(t, err)
			defer stmt.Free()
			alter, err := buildSingleStmt(mock, t, "alter table replay_t add column spare int, algorithm=copy")
			require.NoError(t, err)
			for _, replay := range []string{ddl, alter.GetDdl().GetAlterTable().CreateTmpTableSql} {
				table := build(replay)
				require.Len(t, table.Checks, 1)
				require.Equal(t, tc.name, table.Checks[0].Name)
				require.Equal(t, want, table.Checks[0].Check)
			}
			if tc.sqlOnly {
				disabled, err := buildSingleStmt(mock, t, "alter table replay_t alter check positive not enforced")
				require.NoError(t, err)
				replacement := disabled.GetDdl().GetAlterTable().CopyTableDef
				require.Len(t, replacement.Checks, 1)
				require.False(t, replacement.CheckEnforced("positive"))
				_, err = buildSingleStmt(mock, t, "alter table replay_t alter check positive not enforced, algorithm=inplace")
				require.ErrorContains(t, err, "requires ALGORITHM=COPY")
			}
		})
	}
}
