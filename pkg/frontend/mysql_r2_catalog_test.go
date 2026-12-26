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

package frontend

import (
	"fmt"
	"strings"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func TestMySQLRoutineR2Overloads(t *testing.T) {
	// Upgraded catalogs can have multiple legacy signatures. A fresh 4.2
	// catalog enforces a unique name, so inject the old rows in catalog order.
	ctrl := gomock.NewController(t)
	bh := &backgroundExecTest{}
	bh.init()
	defer gostub.StubFunc(&NewBackgroundExec, bh).Reset()
	ses := newTestSession(t, ctrl)
	defer ses.Close()
	ctx := defines.AttachAccountId(t.Context(), 0)
	dbSQL, err := getSqlForCheckDatabaseByAccount(ctx, "db")
	require.NoError(t, err)
	bh.sql2result[dbSQL] = newMrsForCheckDatabase([][]any{{int64(1)}})
	rows := newMrsForCheckUdfArgs([][]any{
		{`[{"name":"s","type":"varchar"}]`, int32(11), "$1"},
		{`[{"name":"x","type":"int"}]`, int32(15), "$1"},
	})
	bh.sql2result[fmt.Sprintf(checkUdfArgs, "f", "db")] = rows
	for _, tc := range []struct{ ddl, match string }{
		{"create or replace function db.f(x int) returns int return x+2", "where function_id = 15"},
		{"create function if not exists db.f(x int) returns int return 3", ""},
		{"create function if not exists db.f(x double) returns double return x", "insert into"},
	} {
		t.Run(tc.ddl, func(t *testing.T) {
			st, err := parsers.ParseOne(ctx, dialect.MYSQL, tc.ddl, 1)
			require.NoError(t, err)
			defer st.Free()
			bh.executedSQLs = nil
			require.NoError(t, InitFunction(ses, newTestExecCtx(ctx, ctrl), ses.GetTenantInfo(), st.(*tree.CreateFunction)))
			sql := strings.Join(bh.executedSQLs, "\n")
			require.NotContains(t, sql, "where function_id = 11")
			if tc.match == "" {
				require.NotContains(t, sql, "insert into")
				require.NotContains(t, sql, "update mo_catalog")
			} else {
				require.Contains(t, sql, tc.match)
			}
		})
	}
}

func TestMySQLRoutineR2PlanRefresh(t *testing.T) {
	old, updated := &plan.Plan{}, &plan.Plan{}
	cached := &cachedPlan{statements: []cachedStatement{{plan: old, hasConnectionCollation: true}}}
	cw := &TxnComputationWrapper{plan: updated, stmtBorrowed: true, hasSQLUDF: true}
	cached.refresh([]ComputationWrapper{cw}, 0)
	require.Same(t, old, cached.statements[0].plan)
	cw.hasSQLUDF = false
	cached.refresh([]ComputationWrapper{cw}, 0)
	require.Same(t, updated, cached.statements[0].plan)
}

func TestMySQLRoutineR2CatalogEscaping(t *testing.T) {
	name := "db\"quote\\slash"
	require.Equal(t, fmt.Sprintf(checkUdfWithDb, escapeSQLStringForDoubleQuotes(name)), getSqlForCheckUdfWithDb(name))
}

func TestMySQLRoutineR2ResolverQuotes(t *testing.T) {
	// CREATE DATABASE rejects quotes in 4.2 before reaching the catalog.
	// Drive the real resolver against an injected database name to check
	// the emitted SQL independently of that DDL restriction.
	ctrl := gomock.NewController(t)
	bh := &backgroundExecTest{}
	bh.init()
	defer gostub.StubFunc(&NewBackgroundExec, bh).Reset()
	ses := newTestSession(t, ctrl)
	defer ses.Close()
	tcc := ses.GetTxnCompileCtx()
	tcc.execCtx = &ExecCtx{reqCtx: defines.AttachAccountId(t.Context(), 0), ses: ses}
	tcc.SetDatabase("db\"1")
	for _, name := range []string{"ordinary", "f\"1", "f\\name", "f'1"} {
		t.Run(name, func(t *testing.T) {
			bh.executedSQLs = nil
			_, err := tcc.ResolveUdf(name, nil)
			require.Error(t, err)
			query := fmt.Sprintf(`select args, body, language, rettype, db, modified_time, sql_mode from mo_catalog.mo_user_defined_function where name = "%s" and db = "db\"1";`, escapeSQLStringForDoubleQuotes(name))
			require.Contains(t, bh.executedSQLs, query)
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, query, 1)
			require.NoError(t, err)
			stmt.Free()
		})
	}
}

func TestMySQLRoutineR2QualifiedDDL(t *testing.T) {
	for _, sql := range []string{
		"create function db1.f() returns int return 1",
		"drop function db1.f",
		"create procedure db1.p() begin select 1; end",
		"drop procedure db1.p",
	} {
		t.Run(sql, func(t *testing.T) {
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			priv := determinePrivilegeSetOfStatement(stmt)
			require.Equal(t, []string{"db1"}, priv.writeDatabaseTargets)
			require.NotEmpty(t, priv.entries)
			for _, entry := range priv.entries {
				require.Equal(t, "db1", entry.databaseName)
			}
		})
	}
}
