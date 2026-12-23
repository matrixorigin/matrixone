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
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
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
	noOp, err := build("alter table source_t alter check qty enforced")
	require.NoError(t, err)
	require.Equal(t, plan.AlterTable_INPLACE, noOp.GetDdl().GetAlterTable().GetAlgorithmType())
	require.Empty(t, noOp.GetDdl().GetAlterTable().GetActions())
	forced, err := build("alter table source_t alter check qty not enforced, algorithm=copy")
	require.NoError(t, err)
	alter := forced.GetDdl().GetAlterTable()
	require.Equal(t, plan.AlterTable_COPY, alter.AlgorithmType)
	require.Len(t, alter.CopyTableDef.Checks, 2)
	require.Len(t, alter.CopyTableDef.EnforcedChecks(), 1)
	require.Equal(t, "cap", alter.CopyTableDef.EnforcedChecks()[0].Name)
	require.Contains(t, alter.CreateTmpTableSql, " NOT ENFORCED")
	require.Contains(t, alter.InsertTmpDataSql, "SELECT")
	data, err := DeepCopyPlan(forced).Marshal()
	require.NoError(t, err)
	var restoredCopy plan.Plan
	require.NoError(t, restoredCopy.Unmarshal(data))
	require.Empty(t, restoredCopy.GetDdl().GetAlterTable().GetActions())

	copyDef := DeepCopyTableDef(alter.CopyTableDef, true)
	copyDef.Name = source.Name
	mock.ctxt.tables["source_t"] = copyDef
	enabled, err := build("alter table source_t alter constraint qty enforced")
	require.NoError(t, err)
	reenable := enabled.GetDdl().GetAlterTable()
	require.Equal(t, plan.AlterTable_INPLACE, reenable.AlgorithmType)
	require.Empty(t, reenable.InsertTmpDataSql)
	require.Len(t, reenable.Actions, 1)
	require.NotNil(t, reenable.Actions[0].GetAlterReplaceDef())
	require.NotNil(t, reenable.CopyTableDef)
	require.Len(t, reenable.CopyTableDef.EnforcedChecks(), 2)
	require.Len(t, copyDef.EnforcedChecks(), 1, "the source must survive failed validation")

	_, err = build("alter table source_t alter check missing not enforced")
	require.ErrorContains(t, err, "missing")
	require.Equal(t, moerr.ER_CHECK_CONSTRAINT_NOT_FOUND, err.(*moerr.Error).MySQLCode())
	_, err = build("alter table source_t alter check qty enforced, algorithm=inplace")
	require.NoError(t, err)
	like, err := build("create table like_t like source_t")
	require.NoError(t, err)
	clone := like.GetDdl().GetCreateTable().GetTableDef()
	require.Len(t, clone.Checks, 2)
	require.Equal(t, []string{"like_t_chk_1"}, clone.NotEnforcedChecks())
	clone.SetCheckEnforced("like_t_chk_1", true)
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
		require.NoError(t, recoverLegacyChecks(mock.CurrentContext(), source))
		require.Len(t, source.Checks, 1)
		require.Empty(t, source.EnforcedChecks())
		require.Len(t, source.NotEnforcedChecks(), 1)
	}
}

func TestAlterCheckCopyCompanionOptions(t *testing.T) {
	mock := NewMockOptimizer(false)
	build := func(sql string) (*plan.Plan, error) {
		t.Helper()
		stmt, err := mysql.ParseOne(t.Context(), sql, 1)
		require.NoError(t, err)
		defer stmt.Free()
		return BuildPlan(mock.CurrentContext(), stmt, false)
	}
	create, err := build("create table source_t(a int, constraint c check (a > 0) not enforced)")
	require.NoError(t, err)
	source := create.GetDdl().GetCreateTable().GetTableDef()
	mock.ctxt.objects["source_t"] = &plan.ObjectRef{SchemaName: "tpch", Obj: 716}
	mock.ctxt.tables["source_t"] = source

	rename, err := build("alter table source_t alter check c enforced, rename to source_t2, comment = 'copied'")
	require.NoError(t, err)
	alter := rename.GetDdl().GetAlterTable()
	require.Equal(t, plan.AlterTable_INPLACE, alter.GetAlgorithmType())
	require.Len(t, alter.GetActions(), 3)
	require.Equal(t, "source_t2", alter.GetActions()[0].GetAlterName().GetNewName())
	require.Equal(t, "copied", alter.GetActions()[1].GetAlterComment().GetNewComment())
	require.NotNil(t, alter.GetActions()[2].GetAlterReplaceDef())
	require.Empty(t, alter.GetCreateTmpTableSql())
	data, err := DeepCopyPlan(rename).Marshal()
	require.NoError(t, err)
	var restoredRename plan.Plan
	require.NoError(t, restoredRename.Unmarshal(data))
	require.Len(t, restoredRename.GetDdl().GetAlterTable().GetActions(), 3)
	require.Equal(t, "source_t2", restoredRename.GetDdl().GetAlterTable().GetActions()[0].GetAlterName().GetNewName())
	mock.ctxt.objects["source_t2"] = &plan.ObjectRef{SchemaName: "tpch", Obj: 718}
	mock.ctxt.tables["source_t2"] = source
	_, err = build("alter table source_t alter check c enforced, rename to source_t2")
	require.ErrorContains(t, err, "already exists")

	addIndex, err := build("alter table source_t alter check c enforced, add index i (a)")
	require.NoError(t, err)
	require.Equal(t, plan.AlterTable_INPLACE, addIndex.GetDdl().GetAlterTable().GetAlgorithmType())
	_, err = build("alter table source_t alter check c enforced, add foreign key fk (a) references parent_t (a)")
	require.Error(t, err)
}

func TestAlterCheckCopyCommentValidationAndAutoIncrement(t *testing.T) {
	mock := NewMockOptimizer(false)
	build := func(sql string) (*plan.Plan, error) {
		t.Helper()
		stmt, err := mysql.ParseOne(t.Context(), sql, 1)
		require.NoError(t, err)
		defer stmt.Free()
		return BuildPlan(mock.CurrentContext(), stmt, false)
	}
	create, err := build("create table source_t(id int auto_increment primary key, a int, constraint c check (a > 0) not enforced)")
	require.NoError(t, err)
	source := create.GetDdl().GetCreateTable().GetTableDef()
	mock.ctxt.objects["source_t"] = &plan.ObjectRef{SchemaName: "tpch", Obj: 719}
	mock.ctxt.tables["source_t"] = source

	comment := strings.Repeat("x", maxLengthOfTableComment)
	_, err = build("alter table source_t comment = '" + comment + "'")
	require.NoError(t, err)
	copyPlan, err := build("alter table source_t alter check c enforced, comment = '" + comment + "'")
	require.NoError(t, err)
	require.Equal(t, plan.AlterTable_INPLACE, copyPlan.GetDdl().GetAlterTable().GetAlgorithmType())
	require.Empty(t, copyPlan.GetDdl().GetAlterTable().GetCreateTmpTableSql())

	oversized := strings.Repeat("x", maxLengthOfTableComment+1)
	_, inplaceErr := build("alter table source_t comment = '" + oversized + "'")
	require.Error(t, inplaceErr)
	copyErrPlan, copyErr := build("alter table source_t alter check c enforced, comment = '" + oversized + "'")
	require.Nil(t, copyErrPlan)
	require.EqualError(t, copyErr, inplaceErr.Error())

	combined, err := build("alter table source_t alter check c enforced, add column b int, rename to source_t2")
	require.NoError(t, err)
	combinedAlter := combined.GetDdl().GetAlterTable()
	require.Equal(t, plan.AlterTable_COPY, combinedAlter.GetAlgorithmType())
	require.Len(t, combinedAlter.GetActions(), 1)
	require.Equal(t, "source_t2", combinedAlter.GetActions()[0].GetAlterName().GetNewName())
	require.True(t, combinedAlter.GetCopyTableDef().CheckEnforced("c"))
	roundTripData, err := DeepCopyPlan(combined).Marshal()
	require.NoError(t, err)
	var restoredCombined plan.Plan
	require.NoError(t, restoredCombined.Unmarshal(roundTripData))
	require.Len(t, restoredCombined.GetDdl().GetAlterTable().GetActions(), 1)
	require.Equal(t, "source_t2", restoredCombined.GetDdl().GetAlterTable().GetActions()[0].GetAlterName().GetNewName())

	// Standalone AUTO_INCREMENT must keep upstream 4.2-dev INPLACE resolution
	// rather than being promoted to COPY by this PR.
	autoStmt, err := mysql.ParseOne(t.Context(), "alter table source_t auto_increment = 500", 1)
	require.NoError(t, err)
	defer autoStmt.Free()
	autoAlg, err := ResolveAlterTableAlgorithm(t.Context(), autoStmt.(*tree.AlterTable).Options, source)
	require.NoError(t, err)
	require.Equal(t, plan.AlterTable_INPLACE, autoAlg)
}

func TestAlterCheckFinalStateSelectsAlgorithm(t *testing.T) {
	mock := NewMockOptimizer(false)
	build := func(sql string) (*plan.Plan, error) {
		t.Helper()
		stmt, err := mysql.ParseOne(t.Context(), sql, 1)
		require.NoError(t, err)
		defer stmt.Free()
		return BuildPlan(mock.CurrentContext(), stmt, false)
	}
	create, err := build("create table source_t(a int, constraint c check (a > 0) not enforced)")
	require.NoError(t, err)
	source := create.GetDdl().GetCreateTable().GetTableDef()
	mock.ctxt.objects["source_t"] = &plan.ObjectRef{SchemaName: "tpch", Obj: 717}
	mock.ctxt.tables["source_t"] = source

	alter, err := build("alter table source_t alter check c enforced, alter check c not enforced")
	require.NoError(t, err)
	require.Equal(t, plan.AlterTable_INPLACE, alter.GetDdl().GetAlterTable().GetAlgorithmType())
	require.Equal(t, "c", alter.GetDdl().GetAlterTable().GetActions()[1].GetDisableCheck())

	alter, err = build("alter table source_t alter check c not enforced, alter check c enforced")
	require.NoError(t, err)
	require.Equal(t, plan.AlterTable_INPLACE, alter.GetDdl().GetAlterTable().GetAlgorithmType())

	for _, sql := range []string{
		"alter table source_t add h int, modify h bigint",
		"alter table source_t add h int, rename column h to h2",
		"alter table source_t add h int, modify h bigint, alter check c not enforced",
	} {
		alter, err = build(sql)
		require.NoError(t, err, sql)
		require.Equal(t, plan.AlterTable_COPY, alter.GetDdl().GetAlterTable().GetAlgorithmType(), sql)
	}
}

func TestAlterCheckLegacyTableUsesRecoveredChecks(t *testing.T) {
	mock := NewMockOptimizer(false)
	build := func(sql string) (*plan.Plan, error) {
		t.Helper()
		stmt, err := mysql.ParseOne(t.Context(), sql, 1)
		require.NoError(t, err)
		defer stmt.Free()
		return BuildPlan(mock.CurrentContext(), stmt, false)
	}
	create, err := build("create table legacy_t(a int)")
	require.NoError(t, err)
	source := create.GetDdl().GetCreateTable().GetTableDef()
	source.Createsql = "create table legacy_t(a int, constraint c check (a > 0))"
	source.Checks = nil
	mock.ctxt.objects["legacy_t"] = &plan.ObjectRef{SchemaName: "tpch", Obj: 721}
	mock.ctxt.tables["legacy_t"] = source

	disabled, err := build("alter table legacy_t alter check c not enforced")
	require.NoError(t, err)
	disabledAlter := disabled.GetDdl().GetAlterTable()
	require.Equal(t, plan.AlterTable_INPLACE, disabledAlter.GetAlgorithmType())
	require.Len(t, disabledAlter.GetTableDef().GetChecks(), 1)
	require.Equal(t, "c", disabledAlter.GetActions()[0].GetDisableCheck())

	enabled, err := build("alter table legacy_t alter check c enforced")
	require.NoError(t, err)
	enabledAlter := enabled.GetDdl().GetAlterTable()
	require.Equal(t, plan.AlterTable_INPLACE, enabledAlter.GetAlgorithmType())
	require.Empty(t, enabledAlter.GetActions())
	require.Len(t, enabledAlter.GetTableDef().GetChecks(), 1)
}

func TestAlterCheckCompoundFinalDefinition(t *testing.T) {
	mock := NewMockOptimizer(false)
	build := func(sql string) (*plan.Plan, error) {
		t.Helper()
		stmt, err := mysql.ParseOne(t.Context(), sql, 1)
		require.NoError(t, err)
		defer stmt.Free()
		return BuildPlan(mock.CurrentContext(), stmt, false)
	}
	create, err := build("create table source_t (qty int, cap int, constraint qty_ok check (qty >= 0) not enforced, constraint cap_ok check (cap <= 10))")
	require.NoError(t, err)
	source := create.GetDdl().GetCreateTable().GetTableDef()
	mock.ctxt.objects["source_t"] = &plan.ObjectRef{SchemaName: "tpch", Obj: 722}
	mock.ctxt.tables["source_t"] = source
	for _, clauses := range []string{
		"alter check qty_ok enforced, alter check cap_ok not enforced",
		"alter check cap_ok not enforced, alter check qty_ok enforced",
	} {
		t.Run(clauses, func(t *testing.T) {
			built, err := build("alter table source_t " + clauses)
			require.NoError(t, err)
			alter := built.GetDdl().GetAlterTable()
			require.Equal(t, plan.AlterTable_INPLACE, alter.AlgorithmType)
			require.Equal(t, []string{"cap_ok"}, alter.CopyTableDef.NotEnforcedChecks())
			require.Equal(t, []string{"qty_ok"}, source.NotEnforcedChecks())
			data, err := DeepCopyPlan(built).Marshal()
			require.NoError(t, err)
			var restored plan.Plan
			require.NoError(t, restored.Unmarshal(data))
			require.Equal(t, []string{"cap_ok"}, restored.GetDdl().GetAlterTable().CopyTableDef.NotEnforcedChecks())
		})
	}
}
