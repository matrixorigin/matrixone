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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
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
		require.NoError(t, recoverLegacyChecksForCreateLike(mock.CurrentContext(), source))
		require.Len(t, source.Checks, 1)
		require.Empty(t, source.EnforcedChecks())
		require.Len(t, source.NotEnforcedChecks(), 1)
	}
}
