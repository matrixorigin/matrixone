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

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
)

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
					&OptimizeTableStmt{}:             QueryTypeOth,
					&RepairTableStmt{}:               QueryTypeOth,
					&ChecksumTableStmt{}:             QueryTypeOth,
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

func Test_TableMaintenance_StmtKind(t *testing.T) {
	for _, stmt := range []Statement{
		&CheckTableStmt{},
		&OptimizeTableStmt{},
		&RepairTableStmt{},
		&ChecksumTableStmt{},
	} {
		require.Equal(t, compositeResRowType, stmt.StmtKind(), stmt.GetStatementType())
		require.Equal(t, OUTPUT_RESULT_ROW, stmt.StmtKind().OutputType(), stmt.GetStatementType())
		require.Equal(t, RESP_PREBUILD_RESULT_ROW, stmt.StmtKind().RespType(), stmt.GetStatementType())
		require.Equal(t, EXEC_IN_FRONTEND, stmt.StmtKind().ExecLocation(), stmt.GetStatementType())
	}

	require.Equal(t, "", CheckTableOptionNone.String())
	require.Equal(t, "for upgrade", CheckTableOptionForUpgrade.String())
	require.Equal(t, "quick", CheckTableOptionQuick.String())
	require.Equal(t, "fast", CheckTableOptionFast.String())
	require.Equal(t, "medium", CheckTableOptionMedium.String())
	require.Equal(t, "extended", CheckTableOptionExtended.String())
	require.Equal(t, "changed", CheckTableOptionChanged.String())

	require.Equal(t, "", BinlogWriteDefault.String())
	require.Equal(t, "no_write_to_binlog", BinlogWriteNoWriteToBinlog.String())
	require.Equal(t, "local", BinlogWriteLocal.String())

	require.Equal(t, "", RepairTableOptionNone.String())
	require.Equal(t, "quick", RepairTableOptionQuick.String())
	require.Equal(t, "extended", RepairTableOptionExtended.String())
	require.Equal(t, "use_frm", RepairTableOptionUseFrm.String())

	require.Equal(t, "", ChecksumTableOptionNone.String())
	require.Equal(t, "quick", ChecksumTableOptionQuick.String())
	require.Equal(t, "extended", ChecksumTableOptionExtended.String())

	legacyCheck := &CheckTableStmt{
		Tables: TableNames{NewTableName("t1", ObjectNamePrefix{}, nil)},
		Option: CheckTableOptionExtended,
	}
	require.Equal(t, "check table t1 extended", String(legacyCheck, 0))

	fullTbl := NewTableName(
		"t`name",
		ObjectNamePrefix{
			CatalogName:     "cat name",
			SchemaName:      "select",
			ExplicitCatalog: true,
			ExplicitSchema:  true,
		},
		&AtTimeStamp{
			Type: ATTIMESTAMPSNAPSHOT,
			Expr: NewNumVal("sp1", "sp1", false, P_char),
		},
	)
	fullTbl.IcebergRef = NewIcebergNamedRef("main")
	fullCheck := NewCheckTableStmt(TableNames{fullTbl})
	require.Equal(t, "check table `cat name`.`select`.`t``name`{snapshot = sp1} for iceberg ref main", String(fullCheck, dialect.MYSQL))
}

func TestDoStmtKind(t *testing.T) {
	kind := (&Do{}).StmtKind()
	require.Equal(t, EXEC_IN_FRONTEND, kind.ExecLocation())
	require.Equal(t, RESP_STATUS, kind.RespType())
}

func TestAlterPartitionCountFormat(t *testing.T) {
	for _, tc := range []struct {
		typ AlterPartitionOptionType
		sql string
	}{
		{AlterPartitionAddPartition, "alter table t add partition partitions 2"},
		{AlterPartitionCoalescePartition, "alter table t coalesce partition 2"},
	} {
		stmt := NewAlterTable(NewTableName("t", ObjectNamePrefix{}, nil))
		defer stmt.Free()
		stmt.PartitionOption = NewAlterPartitionCountClause(tc.typ, 2)
		require.Equal(t, tc.sql, String(stmt, dialect.MYSQL))
	}
}
