// Copyright 2021 Matrix Origin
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

package tree

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/stretchr/testify/require"
)

func TestLoadGlobalIgnorePolicy(t *testing.T) {
	for _, tc := range []struct {
		name string
		stmt *Load
		want bool
	}{
		{"nil", nil, false},
		{"ordinary", &Load{DuplicateHandling: &DuplicateKeyError{}}, false},
		{"ignore", &Load{DuplicateHandling: &DuplicateKeyIgnore{}}, true},
		{"local", &Load{Local: true, DuplicateHandling: &DuplicateKeyError{}}, false},
		{"local_ignore", &Load{Local: true, DuplicateHandling: &DuplicateKeyIgnore{}}, true},
		{"local_replace", &Load{Local: true, DuplicateHandling: &DuplicateKeyReplace{}}, false},
		{"replace", &Load{DuplicateHandling: &DuplicateKeyReplace{}}, false},
		{"header_only", &Load{Param: &ExternParam{ExParamConst: ExParamConst{Tail: &TailParameter{IgnoredLines: 1}}}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) { require.Equal(t, tc.want, IsIgnoreStatement(tc.stmt)) })
	}
}

func TestQueryType(t *testing.T) {
	type fields struct {
		types map[StatementType]string
	}
	type args struct {
	}
	tests := []struct {
		name   string
		fields fields
		args   args
	}{
		{
			name: "normal",
			fields: fields{
				types: map[StatementType]string{
					&Select{}:          QueryTypeDQL,
					&SelectClause{}:    QueryTypeDQL,
					&MoDump{}:          QueryTypeDQL,
					&ValuesStatement{}: QueryTypeDQL,
					&With{}:            QueryTypeDQL,
					// DDL
					&CreateDatabase{}:      QueryTypeDDL,
					&CreateTable{}:         QueryTypeDDL,
					&CreateView{}:          QueryTypeDDL,
					&CreateIndex{}:         QueryTypeDDL,
					&CreateFunction{}:      QueryTypeDDL,
					&CreateExtension{}:     QueryTypeDDL,
					&AlterView{}:           QueryTypeDDL,
					&AlterDataBaseConfig{}: QueryTypeDDL,
					&DropDatabase{}:        QueryTypeDDL,
					&DropTable{}:           QueryTypeDDL,
					&DropView{}:            QueryTypeDDL,
					&DropIndex{}:           QueryTypeDDL,
					&DropFunction{}:        QueryTypeDDL,
					&TruncateTable{}:       QueryTypeDDL,
					// DML
					&Insert{}: QueryTypeDML,
					&Update{}: QueryTypeDML,
					&Delete{}: QueryTypeDML,
					&Load{}:   QueryTypeDML,
					// DCL
					&CreateAccount{}:        QueryTypeDCL,
					&CreateRole{}:           QueryTypeDCL,
					&CreateUser{}:           QueryTypeDCL,
					&Grant{}:                QueryTypeDCL,
					&GrantPrivilege{}:       QueryTypeDCL,
					&GrantProxy{}:           QueryTypeDCL,
					&GrantRole{}:            QueryTypeDCL,
					&Revoke{}:               QueryTypeDCL,
					&RevokePrivilege{}:      QueryTypeDCL,
					&RevokeRole{}:           QueryTypeDCL,
					&AlterAccount{}:         QueryTypeDCL,
					&AlterUser{}:            QueryTypeDCL,
					&DropAccount{}:          QueryTypeDCL,
					&DropRole{}:             QueryTypeDCL,
					&DropUser{}:             QueryTypeDCL,
					&CreatePublication{}:    QueryTypeDCL,
					&DropPublication{}:      QueryTypeDCL,
					&AlterPublication{}:     QueryTypeDCL,
					&DropCcprSubscription{}: QueryTypeDCL,
					&CreateSQLTask{}:        QueryTypeDDL,
					&AlterSQLTask{}:         QueryTypeDDL,
					&DropSQLTask{}:          QueryTypeDDL,

					// TCL
					&BeginTransaction{}:    QueryTypeTCL,
					&CommitTransaction{}:   QueryTypeTCL,
					&RollbackTransaction{}: QueryTypeTCL,
					&SavePoint{}:           QueryTypeTCL,
					&ReleaseSavePoint{}:    QueryTypeTCL,
					&RollbackToSavePoint{}: QueryTypeTCL,
					// Other
					&LoadExtension{}:  QueryTypeOth,
					&AnalyzeStmt{}:    QueryTypeOth,
					&ExplainAnalyze{}: QueryTypeOth,
					&ExplainFor{}:     QueryTypeOth,
					&ExplainStmt{}:    QueryTypeOth,
					&SetVar{}:         QueryTypeOth,
					&SetDefaultRole{}: QueryTypeOth,
					&SetRole{}:        QueryTypeOth,
					&SetPassword{}:    QueryTypeOth,
					&Declare{}:        QueryTypeOth,
					&Do{}:             QueryTypeOth,
					&TableFunction{}:  QueryTypeOth,
					&Use{}:            QueryTypeOth,
					&PrepareStmt{}:    QueryTypeOth,
					&Execute{}:        QueryTypeOth,
					&Deallocate{}:     QueryTypeOth,
					&Kill{}:           QueryTypeOth,
					// 'Show' prefix statement
					&ShowProcessList{}:               QueryTypeOth,
					&ShowTableStatus{}:               QueryTypeOth,
					&ShowCreateDatabase{}:            QueryTypeOth,
					&ShowCreateView{}:                QueryTypeOth,
					&ShowCreateTable{}:               QueryTypeOth,
					&ShowAccounts{}:                  QueryTypeOth,
					&ShowCollation{}:                 QueryTypeOth,
					&ShowDatabases{}:                 QueryTypeOth,
					&ExecuteSQLTask{}:                QueryTypeOth,
					&ShowSQLTasks{}:                  QueryTypeOth,
					&ShowSQLTaskRuns{}:               QueryTypeOth,
					&ShowErrors{}:                    QueryTypeOth,
					&ShowFunctionOrProcedureStatus{}: QueryTypeOth,
					&ShowGrants{}:                    QueryTypeOth,
					&ShowIndex{}:                     QueryTypeOth,
					&ShowLocks{}:                     QueryTypeOth,
					&ShowNodeList{}:                  QueryTypeOth,
					&ShowStatus{}:                    QueryTypeOth,
					&ShowTableNumber{}:               QueryTypeOth,
					&ShowTables{}:                    QueryTypeOth,
					&ShowTarget{}:                    QueryTypeOth,
					&ShowVariables{}:                 QueryTypeOth,
					&ShowWarnings{}:                  QueryTypeOth,
					&ShowColumns{}:                   QueryTypeOth,
					&ShowCreatePublications{}:        QueryTypeOth,
					&ShowPublications{}:              QueryTypeOth,
					&ShowSubscriptions{}:             QueryTypeOth,
					&ShowCcprSubscriptions{}:         QueryTypeOth,
					&ShowBackendServers{}:            QueryTypeOth,
					&CheckTableStmt{}:                QueryTypeOth,
					&ShowProfileStmt{}:               QueryTypeOth,
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t1 *testing.T) {
			for stmt, queryType := range tt.fields.types {
				require.Equalf(t1, queryType, stmt.GetQueryType(), "statement_type: %s", stmt.GetStatementType())
			}
		})
	}

}

func Test_CreateCDC_StmtKind_InternalFlag(t *testing.T) {
	c1 := &CreateCDC{Internal: true}
	require.Equal(t, defaultStatusTyp, c1.StmtKind())
	c2 := &CreateCDC{Internal: false}
	require.Equal(t, frontendStatusTyp, c2.StmtKind())
}

func Test_DropCDC_StmtKind_InternalFlag(t *testing.T) {
	d1 := &DropCDC{Internal: true}
	require.Equal(t, defaultStatusTyp, d1.StmtKind())
	d2 := &DropCDC{Internal: false}
	require.Equal(t, frontendStatusTyp, d2.StmtKind())
}

func TestExtensionStatementMetadata(t *testing.T) {
	check := func(t *testing.T, stmt Statement, name, query string) {
		t.Helper()
		require.Equal(t, name, stmt.GetStatementType())
		require.Equal(t, query, stmt.GetQueryType())
		require.Equal(t, MakeStmtKind(OUTPUT_UNDEFINED, RESP_STATUS, EXEC_IN_FRONTEND), stmt.StmtKind())
	}
	t.Run("create", func(t *testing.T) {
		check(t, &CreateExtension{}, "Create Extension", QueryTypeDDL)
		stmt := NewCreateExtension("pg", "ext", "/missing.so")
		defer stmt.Free()
		check(t, stmt, "Create Extension", QueryTypeDDL)
		stmt.reset()
		check(t, stmt, "Create Extension", QueryTypeDDL)
	})
	t.Run("load", func(t *testing.T) {
		check(t, &LoadExtension{}, "Load Extension", QueryTypeOth)
		stmt := NewLoadExtension("ext")
		defer stmt.Free()
		check(t, stmt, "Load Extension", QueryTypeOth)
		stmt.reset()
		check(t, stmt, "Load Extension", QueryTypeOth)
	})
}

func TestDoStmtKind(t *testing.T) {
	kind := (&Do{}).StmtKind()
	require.Equal(t, EXEC_IN_FRONTEND, kind.ExecLocation())
	require.Equal(t, RESP_STATUS, kind.RespType())
}

func TestDoFormatsQuotedUserVariables(t *testing.T) {
	stmt := &Do{Exprs: []DoExpr{
		{Target: &VarExpr{Name: "v"}, Expr: &VarExpr{Name: "a-1"}},
		{Target: &VarExpr{Name: "a`b"}, Expr: &VarExpr{Name: "v"}},
	}}
	require.Equal(t, "do @v := @`a-1`, @`a``b` := @v", String(stmt, dialect.MYSQL))
	keyword := &Do{Exprs: []DoExpr{{Target: &VarExpr{Name: "begin"}, Expr: NewNumVal(int64(42), "42", false, P_int64)}}}
	require.Equal(t, "do @`begin` := 42", String(keyword, dialect.MYSQL))
}
