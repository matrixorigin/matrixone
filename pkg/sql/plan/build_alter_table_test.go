// Copyright 2023 Matrix Origin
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
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// Restore shared runtime state before the test-owned resources it may reference close.
func setPlanTestGlobalVariable(t testing.TB, service, name string, value any) {
	t.Helper()
	rt := moruntime.ServiceRuntime(service)
	previous, existed := rt.GetGlobalVariables(name)
	t.Cleanup(func() {
		if existed {
			rt.SetGlobalVariables(name, previous)
		} else {
			rt.CompareAndDeleteGlobalVariables(name, value)
		}
	})
	rt.SetGlobalVariables(name, value)
}

func TestPlanTestExecutorRestoresParentState(t *testing.T) {
	rt := moruntime.ServiceRuntime("")
	original, existed := rt.GetGlobalVariables(moruntime.InternalSQLExecutor)
	if existed {
		require.True(t, rt.CompareAndDeleteGlobalVariables(moruntime.InternalSQLExecutor, original))
	}
	t.Cleanup(func() {
		if current, ok := rt.GetGlobalVariables(moruntime.InternalSQLExecutor); ok {
			rt.CompareAndDeleteGlobalVariables(moruntime.InternalSQLExecutor, current)
		}
		if existed {
			rt.SetGlobalVariables(moruntime.InternalSQLExecutor, original)
		}
	})
	for _, withParent := range []bool{false, true} {
		parent := executor.NewMemExecutor(func(string) (executor.Result, error) {
			return executor.Result{}, nil
		})
		if withParent {
			rt.SetGlobalVariables(moruntime.InternalSQLExecutor, parent)
		}
		t.Run(fmt.Sprintf("parent_present_%t", withParent), func(t *testing.T) {
			proc := testutil.NewProc(t)
			// Registered after the pool owner, this check runs before its destruction.
			t.Cleanup(func() {
				current, ok := rt.GetGlobalVariables(moruntime.InternalSQLExecutor)
				require.Equal(t, withParent, ok)
				if withParent {
					require.Same(t, parent, current)
				}
			})
			installed := executor.NewMemExecutor(func(string) (executor.Result, error) {
				return executor.Result{}, nil
			})
			setPlanTestGlobalVariable(t, proc.GetService(), moruntime.InternalSQLExecutor, installed)
			current, ok := rt.GetGlobalVariables(moruntime.InternalSQLExecutor)
			require.True(t, ok)
			require.Same(t, installed, current)
		})
	}
}

func newAutoIncrementAlterOptimizer(t testing.TB) *MockOptimizer {
	mock := newTestOptimizer(t)
	mock.ctxt.objects["auto_incr_t"] = &ObjectRef{
		SchemaName: "constraint_test",
		ObjName:    "auto_incr_t",
	}
	mock.ctxt.tables["auto_incr_t"] = &TableDef{
		TableType: catalog.SystemOrdinaryRel,
		TblId:     24532,
		Name:      "auto_incr_t",
		Cols: []*ColDef{
			{
				ColId:   0,
				Name:    "id",
				Primary: true,
				Typ: plan.Type{
					Id:       int32(types.T_uint64),
					AutoIncr: true,
				},
				Default: &plan.Default{},
			},
			{
				ColId:   1,
				Name:    "v",
				Typ:     plan.Type{Id: int32(types.T_int32)},
				Default: &plan.Default{},
			},
		},
		Pkey: &plan.PrimaryKeyDef{
			PkeyColName: "id",
			Cols:        []uint64{0},
			Names:       []string{"id"},
		},
	}
	return mock
}

func TestAlterTableCharsetAdmission(t *testing.T) {
	databaseDefaultsProtocol(t, defines.MORPCVersion118)
	for _, tc := range []struct {
		option string
		err    string
	}{
		{"character set latin1", "unsupported character set"},
		{"convert to character set latin1", "unsupported character set"},
		{"character set latin1, algorithm=copy", "unsupported character set"},
		{"add column c int, character set latin1", "unsupported character set"},
		{"character set utf8mb4 collate latin1_bin", "unsupported collation"},
		{"convert to character set utf8mb4 collate utf8mb4_0900_bin", "unsupported collation"},
		{"convert to character set utf8 collate 'binary'", "is not valid for CHARACTER SET"},
		{"character set 'force'", "unsupported character set"},
		{"character set utf8", ""},
		{"convert to character set utf8mb3 collate utf8mb3_bin", ""},
		{"force", ""},
		{"enable keys", ""},
		{"disable keys", ""},
		{"discard tablespace", ""},
		{"import tablespace", ""},
		{"with validation", ""},
		{"without validation", ""},
	} {
		t.Run(tc.option, func(t *testing.T) {
			mock := newAutoIncrementAlterOptimizer(t)
			source := mock.ctxt.tables["auto_incr_t"]
			before, err := source.Marshal()
			require.NoError(t, err)
			p, err := buildSingleStmt(mock, t, "alter table auto_incr_t "+tc.option)
			if tc.err == "" {
				require.NoError(t, err)
				require.NotNil(t, p)
			} else {
				require.ErrorContains(t, err, tc.err)
				require.Nil(t, p)
			}
			after, err := source.Marshal()
			require.NoError(t, err)
			require.Equal(t, before, after, "admission must not rewrite the resolved table")
		})
	}
}

func TestAlterTableAutoIncrementPlan(t *testing.T) {
	for _, tc := range []struct {
		sql        string
		wantOffset uint64
		wantCopy   bool
	}{
		{sql: `ALTER TABLE constraint_test.auto_incr_t AUTO_INCREMENT = 100;`, wantOffset: 99},
		{sql: `ALTER TABLE constraint_test.auto_incr_t AUTO_INCREMENT = 0;`, wantOffset: 0},
		{sql: `ALTER TABLE constraint_test.auto_incr_t AUTO_INCREMENT = 100, ALGORITHM = COPY;`, wantOffset: 99, wantCopy: true},
		{sql: `ALTER TABLE constraint_test.auto_incr_t ADD COLUMN c int, AUTO_INCREMENT = 100;`, wantOffset: 99, wantCopy: true},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			p := mustBuildAndCopy(t, newAutoIncrementAlterOptimizer(t), tc.sql)
			alter := p.GetDdl().GetAlterTable()
			if tc.wantCopy {
				require.Equal(t, plan.AlterTable_COPY, alter.AlgorithmType)
				require.Equal(t, tc.wantOffset, alter.CopyTableDef.AutoIncrOffset)
				require.Len(t, alter.Actions, 1)
				require.Equal(t, tc.wantOffset, alter.Actions[0].GetAlterAutoIncrement().NewOffset)
				copied := DeepCopyPlan(p)
				require.Equal(t, tc.wantOffset,
					copied.GetDdl().GetAlterTable().Actions[0].GetAlterAutoIncrement().NewOffset)
				return
			}
			require.Equal(t, plan.AlterTable_INPLACE, alter.AlgorithmType)
			require.Len(t, alter.Actions, 1)
			require.Equal(t, tc.wantOffset, alter.Actions[0].GetAlterAutoIncrement().NewOffset)
			copied := DeepCopyPlan(p)
			require.Equal(t, tc.wantOffset,
				copied.GetDdl().GetAlterTable().Actions[0].GetAlterAutoIncrement().NewOffset)
		})
	}
}

func TestAlterCopyNewPrimaryKeyRowValue(t *testing.T) {
	mock := newTestOptimizer(t)
	registerDefaultFuncTestTable(t, mock, "CREATE TABLE pk_copy (a INT)")
	for _, tc := range []struct {
		name, clause string
		wantNull     bool
	}{
		{"inline key", "ADD COLUMN b DATETIME PRIMARY KEY", true},
		{"composite key", "ADD COLUMN b INT, ADD PRIMARY KEY (a,b)", true},
		{"explicit default", "ADD COLUMN b INT DEFAULT 7 PRIMARY KEY", false},
		{"auto increment", "ADD COLUMN b INT AUTO_INCREMENT PRIMARY KEY", false},
		{"existing fill", "ADD COLUMN b INT NOT NULL PRIMARY KEY", false},
		{"generated key", "ADD COLUMN b INT AS (a+1) STORED PRIMARY KEY", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := mustBuildAndCopy(t, mock, "ALTER TABLE pk_copy "+tc.clause)
			alter := p.GetDdl().GetAlterTable()
			require.Equal(t, plan.AlterTable_COPY, alter.AlgorithmType)
			key := FindColumn(alter.CopyTableDef.Cols, "b")
			require.True(t, key.NotNull)
			require.False(t, key.Default.NullAbility)
			if tc.wantNull {
				require.Contains(t, alter.InsertTmpDataSql, "(`a`, `b`) SELECT `a`, NULL FROM")
			} else {
				require.NotContains(t, alter.InsertTmpDataSql, "NULL")
			}
		})
	}
}

func TestBuildAlterInsertDataSQLQuotesIdentifiers(t *testing.T) {
	alterCtx := &AlterTableContext{
		schemaName:      "db`name",
		originTableName: "source`table",
		copyTableName:   "copy`table",
		alterColMap: map[string]selectExpr{
			"target`column": {
				sexprType: exprColumnName,
				sexprStr:  "source`column",
			},
		},
	}
	copyTableDef := &TableDef{Cols: []*ColDef{{Name: "target`column"}}}

	sql, err := buildAlterInsertDataSQL(nil, alterCtx, copyTableDef, false)
	require.NoError(t, err)
	require.Equal(t,
		"INSERT INTO `db``name`.`copy``table` (`target``column`) "+
			"SELECT `source``column` FROM `db``name`.`source``table`",
		sql,
	)
	statements, err := mysql.Parse(context.Background(), sql, 1)
	require.NoError(t, err)
	defer func() {
		for _, stmt := range statements {
			stmt.Free()
		}
	}()
	require.Len(t, statements, 1)

	// A replacement column reads its default expression, not a source column.
	// One entry also exercises the first SELECT item independently of map order.
	alterCtx.alterColMap["target`column"] = selectExpr{sexprType: exprConstValue, sexprStr: "42"}
	sql, err = buildAlterInsertDataSQL(nil, alterCtx, copyTableDef, false)
	require.NoError(t, err)
	require.Equal(t,
		"INSERT INTO `db``name`.`copy``table` (`target``column`) "+
			"SELECT 42 FROM `db``name`.`source``table`", sql)
}

func TestAlterTableAutoIncrementRejectsTableWithoutUserAutoColumn(t *testing.T) {
	_, err := buildSingleStmt(newTestOptimizer(t), t,
		`ALTER TABLE constraint_test.t1 AUTO_INCREMENT = 100;`)
	require.ErrorContains(t, err, "does not have an AUTO_INCREMENT column")
}

func TestAlterTable1(t *testing.T) {
	//sql := "ALTER TABLE t1 ADD (d TIMESTAMP, e INT not null);"
	//sql := "ALTER TABLE t1 ADD d INT NOT NULL PRIMARY KEY;"
	sql := "ALTER TABLE t1 MODIFY b INT;"
	mock := newTestOptimizer(t)
	logicPlan, err := buildSingleStmt(mock, t, sql)
	if err != nil {
		t.Fatalf("%+v", err)
	}
	outPutPlan(logicPlan, true, t)
}

func TestInvisibleColumnClausesAreRejected(t *testing.T) {
	tests := []string{
		`CREATE TABLE visibility_create_invisible (id INT, secret INT INVISIBLE);`,
		`ALTER TABLE t1 ADD COLUMN secret INT INVISIBLE;`,
		`ALTER TABLE t1 MODIFY COLUMN b INT INVISIBLE;`,
		`ALTER TABLE t1 CHANGE COLUMN b b INT INVISIBLE;`,
		`ALTER TABLE t1 ALTER COLUMN b SET INVISIBLE;`,
	}

	for _, sql := range tests {
		t.Run(sql, func(t *testing.T) {
			_, err := buildSingleStmt(newTestOptimizer(t), t, sql)
			require.ErrorContains(t, err, "not supported: invisible columns")
		})
	}
}

func TestExplicitVisibleColumnClausesRemainSupported(t *testing.T) {
	for _, sql := range []string{
		`CREATE TABLE visibility_create_visible (id INT VISIBLE);`,
		`ALTER TABLE t1 ALTER COLUMN b SET VISIBLE;`,
	} {
		t.Run(sql, func(t *testing.T) {
			mustBuildAndCopy(t, newTestOptimizer(t), sql)
		})
	}
}

func TestSameNameChangeColumnUsesInplaceAlter(t *testing.T) {
	mock := newMetadataOnlyChangeColumnOptimizer(t)
	const sql = `ALTER TABLE metadata_only CHANGE v v INT NULL COMMENT 'metadata only';`
	logicPlan := mustBuildAndCopy(t, mock, sql)

	alter := logicPlan.GetDdl().GetAlterTable()
	require.Equal(t, plan.AlterTable_INPLACE, alter.AlgorithmType)
	require.NotNil(t, alter.CopyTableDef)
	require.Equal(t, "metadata only", FindColumn(alter.CopyTableDef.Cols, "v").Comment)
	require.Empty(t, FindColumn(mock.ctxt.tables["metadata_only"].Cols, "v").Comment)
	require.NotNil(t, alter.Actions[len(alter.Actions)-1].GetAlterReplaceDef())
}

func TestRenameChangeColumnStillUsesCopyAlter(t *testing.T) {
	mock := newMetadataOnlyChangeColumnOptimizer(t)
	logicPlan := mustBuildAndCopy(t, mock, `ALTER TABLE metadata_only CHANGE v renamed_v INT;`)
	require.Equal(t, plan.AlterTable_COPY, logicPlan.GetDdl().GetAlterTable().AlgorithmType)
}

func TestCaseOnlyChangeColumnUsesCopyAlterAndUpdatesForeignKeyCatalog(t *testing.T) {
	mock := newMetadataOnlyChangeColumnOptimizer(t)
	logicPlan := mustBuildAndCopy(t, mock, `ALTER TABLE metadata_only CHANGE v V INT;`)

	alter := logicPlan.GetDdl().GetAlterTable()
	require.Equal(t, plan.AlterTable_COPY, alter.AlgorithmType)
	require.Equal(t, "V", FindColumn(alter.CopyTableDef.Cols, "v").OriginName)
	// These update the child-side column_name and parent-side refer_column_name
	// entries respectively, so either side of an FK relation retains the new
	// spelling after the COPY replacement.
	require.Equal(t, getSqlForRenameColumn("tpch", "metadata_only", "v", "v", "V"), alter.UpdateFkSqls)
}

func newMetadataOnlyChangeColumnOptimizer(t *testing.T) *MockOptimizer {
	mock := NewMockOptimizer(nil)
	mock.ctxt.objects["metadata_only"] = &ObjectRef{
		SchemaName: "tpch",
		ObjName:    "metadata_only",
	}
	mock.ctxt.tables["metadata_only"] = &TableDef{
		DbName:    "tpch",
		TblId:     987654,
		Name:      "metadata_only",
		TableType: catalog.SystemOrdinaryRel,
		Cols: []*ColDef{
			{
				ColId:      1,
				Name:       "id",
				OriginName: "id",
				Primary:    true,
				Typ: plan.Type{
					Id:          int32(types.T_int32),
					NotNullable: true,
					Width:       32,
					Scale:       -1,
				},
				Default: &plan.Default{NullAbility: false},
			},
			{
				ColId:      2,
				Name:       "v",
				OriginName: "v",
				Typ:        plan.Type{Id: int32(types.T_int32), Width: 32, Scale: -1},
				Default:    &plan.Default{NullAbility: true},
			},
		},
		Name2ColIndex: map[string]int32{"id": 0, "v": 1},
		Pkey: &plan.PrimaryKeyDef{
			PkeyColName: "id",
			Cols:        []uint64{1},
			Names:       []string{"id"},
		},
		Indexes: []*plan.IndexDef{{
			IndexName:      "idx_v",
			Parts:          []string{"v"},
			IndexTableName: "__mo_index_metadata_only_v",
			TableExist:     true,
		}},
	}
	proc := testutil.NewProc(t)
	proc.ReplaceTopCtx(defines.AttachAccountId(context.Background(), catalog.System_Account))
	mock.ctxt.GetProcessFunc = func() *process.Process { return proc }
	setPlanTestGlobalVariable(t, proc.GetService(), moruntime.InternalSQLExecutor,
		executor.NewMemExecutor(func(sql string) (executor.Result, error) {
			require.Equal(t,
				"SELECT name, is_visible FROM mo_catalog.mo_indexes WHERE table_id = 987654", sql)
			result := executor.NewMemResult(
				[]types.Type{types.T_varchar.ToType(), types.T_int8.ToType()}, proc.Mp(),
			)
			result.NewBatchWithRowCount(1)
			require.NoError(t, executor.AppendStringRows(result, 0, []string{"idx_v"}))
			require.NoError(t, executor.AppendFixedRows(result, 1, []int8{1}))
			return result.GetResult(), nil
		}),
	)
	return mock
}

func TestAlterTableAddColumns(t *testing.T) {
	mock := newTestOptimizer(t)
	// CREATE TABLE t1 (a INTEGER, b CHAR(10));
	sqls := []string{
		`ALTER TABLE t1 ADD d TIMESTAMP;`,
		//`ALTER TABLE t1 ADD (d TIMESTAMP, e INT not null);`,
		//`ALTER TABLE t2 ADD c INT PRIMARY KEY;`,
		//`ALTER TABLE t2 ADD c INT PRIMARY KEY PRIMARY KEY;`,
		//`ALTER TABLE t2 ADD c INT PRIMARY KEY PRIMARY KEY PRIMARY KEY;`,
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestAlterTableCopySupportsForeignKeyOnAddedColumn(t *testing.T) {
	for _, sql := range []string{
		`ALTER TABLE t1 ADD COLUMN parent_id BIGINT, ADD CONSTRAINT fk_t1_parent FOREIGN KEY (parent_id) REFERENCES t1(a)`,
		`ALTER TABLE t1 ADD CONSTRAINT fk_t1_parent FOREIGN KEY (parent_id) REFERENCES t1(a), ADD COLUMN parent_id BIGINT`,
	} {
		t.Run(sql, func(t *testing.T) {
			logicPlan := mustBuildAndCopy(t, newTestOptimizer(t), sql)

			alter := logicPlan.GetDdl().GetAlterTable()
			require.Equal(t, plan.AlterTable_COPY, alter.AlgorithmType)
			require.Len(t, alter.CopyTableDef.Fkeys, 1)
			require.Len(t, alter.Actions, 1)
			require.NotNil(t, alter.Actions[0].GetAddFk())
			require.NotEmpty(t, alter.DetectSqls)
			require.NotEmpty(t, alter.UpdateFkSqls)

			fk := alter.CopyTableDef.Fkeys[0]
			require.Equal(t, "fk_t1_parent", fk.Name)
			require.Equal(t, uint64(0), fk.ForeignTbl)
			require.Equal(t, "parent_id", FindColumn(alter.CopyTableDef.Cols, "parent_id").Name)
			require.Contains(t, alter.CreateTmpTableSql, "CONSTRAINT `fk_t1_parent`")
			require.Contains(t, alter.CreateTmpTableSql, "FOREIGN KEY (`parent_id`)")

			copied := DeepCopyPlan(logicPlan).GetDdl().GetAlterTable()
			require.Equal(t, "fk_t1_parent", copied.Actions[0].GetAddFk().GetFkey().GetName())
		})
	}
}

func TestAlterTableCopyForeignKeyUsesAddedUniqueIndex(t *testing.T) {
	for _, sql := range []string{
		`ALTER TABLE constraint_test.t1
			ADD COLUMN parent_code BIGINT,
			ADD COLUMN ref_code BIGINT,
			ADD UNIQUE INDEX uk_parent(parent_code),
			ADD CONSTRAINT fk_self FOREIGN KEY (ref_code)
				REFERENCES constraint_test.t1(parent_code)`,
		`ALTER TABLE constraint_test.t1
			ADD COLUMN parent_code BIGINT,
			ADD COLUMN ref_code BIGINT,
			ADD CONSTRAINT fk_self FOREIGN KEY (ref_code)
				REFERENCES constraint_test.t1(parent_code),
			ADD UNIQUE INDEX uk_parent(parent_code)`,
	} {
		t.Run(sql, func(t *testing.T) {
			logicPlan := mustBuildAndCopy(t, newTestOptimizer(t), sql)

			alter := logicPlan.GetDdl().GetAlterTable()
			require.Equal(t, plan.AlterTable_COPY, alter.AlgorithmType)
			require.Len(t, alter.CopyTableDef.Fkeys, 1)
			require.Equal(t, "uk_parent", alter.CopyTableDef.Fkeys[0].ReferencedIndexName)
			require.Contains(t, alter.CreateTmpTableSql, "UNIQUE KEY `uk_parent` (`parent_code`)")
			require.Contains(t, alter.CreateTmpTableSql, "CONSTRAINT `fk_self`")

			require.Len(t, alter.Actions, 2)
			require.NotNil(t, alter.Actions[0].GetAddIndex())
			require.Equal(t, "uk_parent", alter.Actions[1].GetAddFk().GetFkey().GetReferencedIndexName())
		})
	}
}

func TestAlterTableCopySupportsExternalForeignKeyOnAddedColumn(t *testing.T) {
	logicPlan := mustBuildAndCopy(t, newTestOptimizer(t), `
		ALTER TABLE constraint_test.t1
		ADD COLUMN parent_id INT,
		ADD CONSTRAINT fk_t1_external FOREIGN KEY (parent_id)
			REFERENCES constraint_test.replace_fk_p(id)`)

	alter := logicPlan.GetDdl().GetAlterTable()
	require.Equal(t, plan.AlterTable_COPY, alter.AlgorithmType)
	require.Len(t, alter.CopyTableDef.Fkeys, 1)
	require.Len(t, alter.Actions, 1)
	require.Len(t, alter.DetectSqls, 1)
	require.Len(t, alter.UpdateFkSqls, 1)

	addFk := alter.Actions[0].GetAddFk()
	require.NotNil(t, addFk)
	require.Equal(t, "constraint_test", addFk.DbName)
	require.Equal(t, "replace_fk_p", addFk.TableName)
	require.Equal(t, []string{"parent_id"}, addFk.Cols)
	require.Equal(t, uint64(77001), addFk.Fkey.ForeignTbl)
	require.Contains(t, alter.CreateTmpTableSql, "CONSTRAINT `fk_t1_external`")
	require.Contains(t, alter.DetectSqls[0], "`constraint_test`.`replace_fk_p`")
}

// Issue #30254: MySQL installs a FOREIGN KEY declared under
// foreign_key_checks=0 without validating pre-existing child rows; the
// orphan survives and only later DML is rejected. With checks enabled the
// detect SQLs must still reject orphans at DDL time.
func TestAlterTableForeignKeyChecksDisabledSkipsDetectSqls(t *testing.T) {
	for _, parent := range []struct {
		name      string
		column    string
		reference string
	}{
		{name: "external", column: "INT", reference: "constraint_test.replace_fk_p(id)"},
		{name: "self", column: "BIGINT", reference: "constraint_test.t1(a)"},
	} {
		for _, algorithm := range []plan.AlterTable_AlgorithmType{plan.AlterTable_COPY, plan.AlterTable_INPLACE} {
			for _, tc := range []struct {
				name        string
				checks      int64
				resolveErr  error
				wantDetects int
			}{
				{name: "enabled", checks: 1, wantDetects: 1},
				{name: "disabled", checks: 0, wantDetects: 0},
				{name: "resolution error", resolveErr: errors.New("foreign_key_checks unavailable")},
			} {
				t.Run(parent.name+"/"+algorithm.String()+"/"+tc.name, func(t *testing.T) {
					mock := newTestOptimizer(t)
					originalContext := mock.ctxt
					mock.ctxt.ResolveVariableFunc = func(name string, system, global bool) (interface{}, error) {
						if name == "foreign_key_checks" {
							return tc.checks, tc.resolveErr
						}
						return originalContext.ResolveVariable(name, system, global)
					}

					addColumn := fmt.Sprintf("ADD COLUMN parent_id %s,", parent.column)
					if algorithm == plan.AlterTable_INPLACE {
						typ := types.T_int32
						if parent.column == "BIGINT" {
							typ = types.T_int64
						}
						table := mock.ctxt.tablesByQualifiedName[mockQualifiedTableName("constraint_test", "t1")]
						table.Cols = append(table.Cols, &plan.ColDef{Name: "parent_id", OriginName: "parent_id", ColId: 10, Typ: typ.ToType().PlanType(), Default: &plan.Default{}})
						addColumn = ""
					}
					logicPlan, err := buildSingleStmt(mock, t, fmt.Sprintf(`
					ALTER TABLE constraint_test.t1 %s
						ADD CONSTRAINT fk_t1_parent FOREIGN KEY (parent_id) REFERENCES %s`,
						addColumn, parent.reference))
					if tc.resolveErr != nil {
						require.ErrorIs(t, err, tc.resolveErr)
						return
					}
					require.NoError(t, err)

					alter := logicPlan.GetDdl().GetAlterTable()
					require.Equal(t, algorithm, alter.AlgorithmType)
					addFKs := 0
					for _, action := range alter.Actions {
						if action.GetAddFk() != nil {
							addFKs++
							require.Equal(t, "fk_t1_parent", action.GetAddFk().Fkey.Name)
						}
					}
					require.Equal(t, 1, addFKs, "the constraint definition must be installed in both modes")
					if algorithm == plan.AlterTable_COPY {
						require.Len(t, alter.CopyTableDef.Fkeys, 1)
					}
					require.Len(t, alter.UpdateFkSqls, 1,
						"catalog maintenance for the new FK must still be planned")
					require.Len(t, alter.DetectSqls, tc.wantDetects)
				})
			}
		}
	}
}

func TestAlterTableCopyRejectsDuplicateForeignKeyName(t *testing.T) {
	mock := newTestOptimizer(t)
	tableDef := mock.ctxt.tablesByQualifiedName[mockQualifiedTableName("constraint_test", "t1")]
	tableDef.Fkeys = []*plan.ForeignKeyDef{{Name: "FK_T1_PARENT"}}

	_, err := buildSingleStmt(mock, t, `
		ALTER TABLE constraint_test.t1
		ADD COLUMN parent_id BIGINT,
		ADD CONSTRAINT fk_t1_parent FOREIGN KEY (parent_id)
			REFERENCES constraint_test.t1(a)`)
	require.ErrorContains(t, err, "Duplicate foreign key constraint name 'fk_t1_parent'")
}

func TestNextAlterCopyColumnIDIsUnique(t *testing.T) {
	const unknownColumnID = ^uint64(0)
	cols := []*ColDef{{ColId: 1}, {ColId: unknownColumnID}}
	require.Equal(t, unknownColumnID-1, nextAlterCopyColumnID(cols))
}

func TestAlterTableAddColumnInheritsTableDefaultCharset(t *testing.T) {
	testCases := []struct {
		name string
		sql  string
		want uint32
	}{
		{
			name: "inherits table utf8mb4_bin",
			sql:  "alter table t1 add column d varchar(10)",
			want: uint32(types.CharsetUTF8MB4Bin),
		},
		{
			name: "column collation overrides table",
			sql:  "alter table t1 add column d varchar(10) collate utf8mb4_general_ci",
			want: uint32(types.CharsetUTF8),
		},
		{
			name: "column charset overrides table",
			sql:  "alter table t1 add column d varchar(10) character set utf8mb4",
			want: uint32(types.CharsetUTF8),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			mock := newTestOptimizer(t)
			mock.ctxt.tables["t1"].DefaultCharset = uint32(types.CharsetUTF8MB4Bin)

			logicPlan, err := buildSingleStmt(mock, t, tc.sql)
			assert.NoError(t, err)
			newCol := FindColumn(logicPlan.GetDdl().GetAlterTable().CopyTableDef.Cols, "d")
			if assert.NotNil(t, newCol) {
				assert.Equal(t, tc.want, newCol.Typ.Charset)
			}
		})
	}
}

func TestAlterTableAddColumnOverridesBinaryTableCharsetBeforeTypeConversion(t *testing.T) {
	for _, clause := range []string{
		"character set utf8mb4",
		"collate utf8mb4_general_ci",
	} {
		t.Run(clause, func(t *testing.T) {
			mock := newTestOptimizer(t)
			mock.ctxt.tables["t1"].DefaultCharset = uint32(types.CharsetBinary)

			logicPlan, err := buildSingleStmt(mock, t,
				"alter table t1 add column d varchar(10) "+clause)
			if !assert.NoError(t, err) {
				return
			}
			newCol := FindColumn(logicPlan.GetDdl().GetAlterTable().CopyTableDef.Cols, "d")
			if assert.NotNil(t, newCol) {
				assert.Equal(t, int32(types.T_varchar), newCol.Typ.Id)
				assert.Equal(t, uint32(types.CharsetUTF8), newCol.Typ.Charset)
			}
		})
	}
}

func TestAlterZeroWidthVarchar(t *testing.T) {
	for _, evolved := range []bool{false, true} {
		mock := newTestOptimizer(t)
		source, err := buildTestCreateTableStmt(mock, "create table zero_width(v varchar(0))")
		require.NoError(t, err)
		require.Zero(t, FindColumn(source.Cols, "v").Typ.Width)
		if evolved {
			source.FeatureFlag |= features.SchemaEvolved
		}
		mock.ctxt.tables["zero_width"] = source
		mock.ctxt.objects["zero_width"] = &ObjectRef{SchemaName: "tpch", ObjName: "zero_width"}
		for _, clause := range []string{"modify v varchar(10)", "change v v varchar(10)"} {
			sql := "alter table zero_width " + clause
			p, err := buildSingleStmt(mock, t, sql)
			require.NoError(t, err)
			require.Equal(t, plan.AlterTable_INPLACE, p.GetDdl().GetAlterTable().AlgorithmType)
			_, err = buildSingleStmt(mock, t, sql+", algorithm=inplace")
			require.NoError(t, err)
		}
		p, err := buildSingleStmt(mock, t, "alter table zero_width modify v varchar(0) comment 'unchanged width', algorithm=inplace")
		require.NoError(t, err)
		require.Equal(t, plan.AlterTable_INPLACE, p.GetDdl().GetAlterTable().AlgorithmType)
	}
}

func TestAlterEnumCollationRequiresCopy(t *testing.T) {
	stmt := mustParseStmt(t, t.Context(), "create table t (e enum('a','b'))")
	defer stmt.Free()
	column := stmt.(*tree.CreateTable).Defs[0].(*tree.ColumnTableDef)
	typ, err := getColumnTypeFromAst(t.Context(), column, uint32(types.CharsetUTF8MB4Bin), nil)
	require.NoError(t, err)
	old := &ColDef{Typ: typ}
	unchanged, err := storageAgnosticType(t.Context(), column, old, uint32(types.CharsetUTF8MB4Bin))
	require.NoError(t, err)
	require.True(t, unchanged)
	unchanged, err = storageAgnosticType(t.Context(), column, old, uint32(types.CharsetUTF8))
	require.NoError(t, err)
	require.False(t, unchanged)
}

func TestAlterTableModifyColumnInheritsTableDefaultCharset(t *testing.T) {
	mock := newTestOptimizer(t)
	mock.ctxt.tables["t1"].DefaultCharset = uint32(types.CharsetUTF8MB4Bin)

	logicPlan, err := buildSingleStmt(mock, t, "alter table t1 modify column b char(20)")
	assert.NoError(t, err)
	newCol := FindColumn(logicPlan.GetDdl().GetAlterTable().CopyTableDef.Cols, "b")
	if assert.NotNil(t, newCol) {
		assert.Equal(t, uint32(types.CharsetUTF8MB4Bin), newCol.Typ.Charset)
	}
}

func TestAlterTableModifyColumnCharsetOverridesTableDefault(t *testing.T) {
	for _, tc := range []struct {
		name        string
		clause      string
		wantType    int32
		wantCharset uint32
	}{
		{
			name:        "utf8mb4 resets to its default collation",
			clause:      "character set utf8mb4",
			wantType:    int32(types.T_char),
			wantCharset: uint32(types.CharsetUTF8),
		},
		{
			name:        "general ci overrides the binary table charset",
			clause:      "collate utf8mb4_general_ci",
			wantType:    int32(types.T_char),
			wantCharset: uint32(types.CharsetUTF8),
		},
		{
			name:        "binary changes the physical string type",
			clause:      "character set binary",
			wantType:    int32(types.T_binary),
			wantCharset: uint32(types.CharsetBinary),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := newTestOptimizer(t)
			mock.ctxt.tables["t1"].DefaultCharset = uint32(types.CharsetBinary)
			logicPlan, err := buildSingleStmt(mock, t,
				"alter table t1 modify column b char(20) "+tc.clause)
			if !assert.NoError(t, err) {
				return
			}
			newCol := FindColumn(logicPlan.GetDdl().GetAlterTable().CopyTableDef.Cols, "b")
			if assert.NotNil(t, newCol) {
				assert.Equal(t, tc.wantType, newCol.Typ.Id)
				assert.Equal(t, tc.wantCharset, newCol.Typ.Charset)
			}
		})
	}
}

func TestAlterTableAddColumnCharacterSetBinaryChangesType(t *testing.T) {
	mock := newTestOptimizer(t)
	logicPlan, err := buildSingleStmt(mock, t,
		"alter table t1 add column d varchar(10) character set binary")
	if !assert.NoError(t, err) {
		return
	}
	newCol := FindColumn(logicPlan.GetDdl().GetAlterTable().CopyTableDef.Cols, "d")
	if assert.NotNil(t, newCol) {
		assert.Equal(t, int32(types.T_varbinary), newCol.Typ.Id)
		assert.Equal(t, uint32(types.CharsetBinary), newCol.Typ.Charset)
	}
}

func TestAlterTableCopyPreservesFinalColumnReplacementIdentity(t *testing.T) {
	for _, sql := range []string{
		`ALTER TABLE t1 DROP COLUMN b, ADD COLUMN b INT;`,
		`ALTER TABLE t1 RENAME COLUMN b TO tmp, DROP COLUMN tmp, ADD COLUMN b INT;`,
		`ALTER TABLE t1 DROP COLUMN b, ADD COLUMN tmp INT, RENAME COLUMN tmp TO b;`,
	} {
		t.Run(sql, func(t *testing.T) {
			logicPlan, err := buildSingleStmt(newTestOptimizer(t), t, sql)
			assert.NoError(t, err)

			alter := logicPlan.GetDdl().GetAlterTable()
			oldCol := FindColumn(alter.TableDef.Cols, "b")
			newCol := FindColumn(alter.CopyTableDef.Cols, "b")
			if assert.NotNil(t, oldCol) && assert.NotNil(t, newCol) {
				assert.NotEqual(t,
					[]uint64{oldCol.ColId, uint64(oldCol.Seqnum)},
					[]uint64{newCol.ColId, uint64(newCol.Seqnum)},
				)
				_, mapped := alter.ChangeTblColIdMap[oldCol.ColId]
				assert.False(t, mapped)
			}
		})
	}
}

func TestAlterTableCopySupportsActionsOnEarlierAddedColumn(t *testing.T) {
	for _, tc := range []struct {
		name               string
		sql                string
		finalName          string
		wantSelectFragment string
	}{
		{
			name:      "rename",
			sql:       `ALTER TABLE t1 ADD COLUMN tmp INT, RENAME COLUMN tmp TO added_col;`,
			finalName: "added_col",
		},
		{
			name:      "modify",
			sql:       `ALTER TABLE t1 ADD COLUMN tmp INT, MODIFY COLUMN tmp BIGINT;`,
			finalName: "tmp",
		},
		{
			name:      "change",
			sql:       `ALTER TABLE t1 ADD COLUMN tmp INT, CHANGE COLUMN tmp added_col BIGINT;`,
			finalName: "added_col",
		},
		{
			name:               "rename implicit non-null default",
			sql:                `ALTER TABLE t1 ADD COLUMN tmp INT NOT NULL, RENAME COLUMN tmp TO added_col;`,
			finalName:          "added_col",
			wantSelectFragment: "0",
		},
		{
			name:               "modify implicit non-null default",
			sql:                `ALTER TABLE t1 ADD COLUMN tmp INT NOT NULL, MODIFY COLUMN tmp BIGINT NOT NULL;`,
			finalName:          "tmp",
			wantSelectFragment: "0",
		},
		{
			name:               "change implicit non-null default",
			sql:                `ALTER TABLE t1 ADD COLUMN tmp INT NOT NULL, CHANGE COLUMN tmp added_col BIGINT NOT NULL;`,
			finalName:          "added_col",
			wantSelectFragment: "0",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logicPlan := mustBuildAndCopy(t, newTestOptimizer(t), tc.sql)

			alter := logicPlan.GetDdl().GetAlterTable()
			require.Equal(t, plan.AlterTable_COPY, alter.AlgorithmType)
			require.NotNil(t, FindColumn(alter.CopyTableDef.Cols, tc.finalName))

			selectParts := strings.SplitN(alter.InsertTmpDataSql, " SELECT ", 2)
			require.Len(t, selectParts, 2)
			selectList := strings.SplitN(selectParts[1], " FROM ", 2)
			require.Len(t, selectList, 2)
			require.NotContains(t, selectList[0], "`tmp`",
				"a column added by the same ALTER cannot be read from the source table")
			if tc.wantSelectFragment != "" {
				require.Contains(t, selectList[0], tc.wantSelectFragment)
			}
		})
	}

	for _, sql := range []string{
		`ALTER TABLE t1 MODIFY COLUMN missing_col BIGINT`,
		`ALTER TABLE t1 MODIFY COLUMN missing_col BIGINT, ALGORITHM=INPLACE`,
		`ALTER TABLE t1 MODIFY COLUMN missing_col BIGINT, ALGORITHM=COPY`,
	} {
		_, err := buildSingleStmt(newTestOptimizer(t), t, sql)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrBadFieldError), sql)
	}
}

func TestAlterTableInplaceAllowsReplacingEarlierDroppedIndexName(t *testing.T) {
	for _, tc := range []struct {
		name           string
		existingUnique bool
		addClause      string
	}{
		{name: "secondary with secondary", addClause: "ADD INDEX idx(b)"},
		{name: "secondary with unique", addClause: "ADD UNIQUE INDEX idx(b)"},
		{name: "unique with unique", existingUnique: true, addClause: "ADD UNIQUE INDEX idx(b)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := newTestOptimizer(t)
			mock.ctxt.tables["t1"].Indexes = []*plan.IndexDef{{
				IndexName:  "idx",
				Parts:      []string{"a"},
				Unique:     tc.existingUnique,
				IndexAlgo:  catalog.MoIndexDefaultAlgo.ToString(),
				TableExist: true,
			}}

			logicPlan := mustBuildAndCopy(t, mock, "ALTER TABLE t1 DROP INDEX idx, "+tc.addClause)
			require.Equal(t, plan.AlterTable_INPLACE,
				logicPlan.GetDdl().GetAlterTable().AlgorithmType)
		})
	}
}

func TestAlterTableInplaceRejectsDuplicateIndexBeforeDrop(t *testing.T) {
	mock := newTestOptimizer(t)
	mock.ctxt.tables["t1"].Indexes = []*plan.IndexDef{{
		IndexName:  "idx",
		Parts:      []string{"a"},
		IndexAlgo:  catalog.MoIndexDefaultAlgo.ToString(),
		TableExist: true,
	}}

	_, err := buildSingleStmt(mock, t,
		"ALTER TABLE t1 ADD INDEX idx(b), DROP INDEX idx")
	require.Error(t, err)
}

func TestRenameIndexPlan(t *testing.T) {
	mock := newTestOptimizer(t)
	source := mock.ctxt.tables["t1"]
	source.Indexes = []*plan.IndexDef{
		{IndexName: "IX", Parts: []string{"a"}, IndexTableName: "hidden_a", TableExist: true},
		{IndexName: "iy", Parts: []string{"b"}, IndexTableName: "hidden_b", TableExist: true},
	}
	const prefix = "alter table t1 "
	for _, tc := range []struct {
		clause string
		code   uint16
	}{
		{"rename key missing to dst", moerr.ErrKeyDoesNotExist},
		{"rename key `PRIMARY` to dst", moerr.ErrWrongNameForIndex},
		{"rename index ix to `Primary`", moerr.ErrWrongNameForIndex},
		{"rename key ix to " + strings.Repeat("x", 65), moerr.ErrTooLongIdent},
		{"rename key ix to IY", moerr.ErrDuplicateKey},
		{"rename key ix to z, add key Z(a)", moerr.ErrDuplicateKey},
		{"rename key ix to z, rename key ix to other", moerr.ErrKeyDoesNotExist},
		{"drop key ix, rename key ix to other", moerr.ErrKeyDoesNotExist},
	} {
		_, err := buildSingleStmt(mock, t, prefix+tc.clause)
		require.True(t, moerr.IsMoErrCode(err, tc.code), "%s: %v", tc.clause, err)
	}
	p := mustBuildAndCopy(t, mock, prefix+"rename key ix to tmp, rename index iy to ix, rename key tmp to iy, algorithm=inplace")
	a := p.GetDdl().GetAlterTable()
	require.Equal(t, plan.AlterTable_INPLACE, a.AlgorithmType)
	require.Nil(t, a.CopyTableDef)
	require.Empty(t, a.UpdateFkSqls)
	require.Equal(t, "IX", source.Indexes[0].IndexName)
	require.Equal(t, "IX", a.Actions[0].GetRenameIndex().OldName)

	clone := DeepCopyPlan(p).GetDdl().GetAlterTable()
	data, err := clone.Marshal()
	require.NoError(t, err)
	var wire plan.AlterTable
	require.NoError(t, wire.Unmarshal(data))
	require.Equal(t, a.Actions, wire.Actions)
	clone.Actions[0].GetRenameIndex().NewName = "other"
	require.Equal(t, "tmp", a.Actions[0].GetRenameIndex().NewName)
}

func TestIndexNameLookupIsCaseInsensitiveAndPreservesCatalogCase(t *testing.T) {
	newMock := func() *MockOptimizer {
		mock := newTestOptimizer(t)
		mock.ctxt.tables["t1"].Indexes = []*plan.IndexDef{{
			IndexName:  "MixedCaseIdx",
			Parts:      []string{"a"},
			IndexAlgo:  catalog.MoIndexDefaultAlgo.ToString(),
			TableExist: true,
		}}
		return mock
	}

	t.Run("standalone create", func(t *testing.T) {
		logicPlan := mustBuildAndCopy(t, newTestOptimizer(t), "CREATE INDEX MixedCaseIdx ON t1(b)")
		indexes := logicPlan.GetDdl().GetCreateIndex().GetIndex().GetTableDef().GetIndexes()
		require.Len(t, indexes, 1)
		require.Equal(t, "MixedCaseIdx", indexes[0].IndexName)
	})

	t.Run("alter visibility", func(t *testing.T) {
		logicPlan := mustBuildAndCopy(t, newMock(), "ALTER TABLE t1 ALTER INDEX mixedcaseidx INVISIBLE")
		action := logicPlan.GetDdl().GetAlterTable().Actions[0].GetAlterIndex()
		require.Equal(t, "MixedCaseIdx", action.IndexName)
	})

	t.Run("alter drop", func(t *testing.T) {
		logicPlan := mustBuildAndCopy(t, newMock(), "ALTER TABLE t1 DROP INDEX MIXEDCASEIDX")
		action := logicPlan.GetDdl().GetAlterTable().Actions[0].GetDrop()
		require.Equal(t, "MixedCaseIdx", action.Name)
	})

	t.Run("standalone drop", func(t *testing.T) {
		logicPlan := mustBuildAndCopy(t, newMock(), "DROP INDEX mixedcaseidx ON t1")
		require.Equal(t, "MixedCaseIdx", logicPlan.GetDdl().GetDropIndex().IndexName)
	})

	t.Run("create rejects case-only duplicate", func(t *testing.T) {
		_, err := buildSingleStmt(newMock(), t,
			"CREATE INDEX mixedcaseidx ON t1(b)")
		require.Error(t, err)
	})
}

func TestUnicodeIndexNamesUseSameCreationAndLookupContract(t *testing.T) {
	newMock := func(names ...string) *MockOptimizer {
		mock := newTestOptimizer(t)
		for i, name := range names {
			part := "a"
			if i > 0 {
				part = "b"
			}
			mock.ctxt.tables["t1"].Indexes = append(mock.ctxt.tables["t1"].Indexes, &plan.IndexDef{
				IndexName:  name,
				Parts:      []string{part},
				IndexAlgo:  catalog.MoIndexDefaultAlgo.ToString(),
				TableExist: true,
			})
		}
		return mock
	}

	t.Run("inline create preserves distinct final sigma", func(t *testing.T) {
		logicPlan := mustBuildAndCopy(t, newTestOptimizer(t), "CREATE TABLE unicode_idx (a INT, b INT, KEY `Σ` (a), KEY `ς` (b))")
		indexes := logicPlan.GetDdl().GetCreateTable().GetTableDef().GetIndexes()
		require.Len(t, indexes, 2)
		require.Equal(t, "Σ", indexes[0].IndexName)
		require.Equal(t, "ς", indexes[1].IndexName)
	})

	t.Run("standalone create follows inline duplicate rules", func(t *testing.T) {
		logicPlan, err := buildSingleStmt(newMock("Σ"), t,
			"CREATE INDEX `ς` ON t1(b)")
		require.NoError(t, err)
		indexes := logicPlan.GetDdl().GetCreateIndex().GetIndex().GetTableDef().GetIndexes()
		require.Len(t, indexes, 1)
		require.Equal(t, "ς", indexes[0].IndexName)

		_, err = buildSingleStmt(newMock("Σ"), t,
			"CREATE INDEX `σ` ON t1(b)")
		require.Error(t, err)
	})

	t.Run("standalone drop resolves unique catalog object", func(t *testing.T) {
		logicPlan, err := buildSingleStmt(newMock("Σ", "ς"), t,
			"DROP INDEX `ς` ON t1")
		require.NoError(t, err)
		require.Equal(t, "ς", logicPlan.GetDdl().GetDropIndex().IndexName)

		logicPlan = mustBuildAndCopy(t, newMock("Σ", "ς"), "DROP INDEX `σ` ON t1")
		require.Equal(t, "Σ", logicPlan.GetDdl().GetDropIndex().IndexName)
	})

	t.Run("sequential alter keeps distinct state", func(t *testing.T) {
		logicPlan := mustBuildAndCopy(t, newMock("Σ", "ς"), "ALTER TABLE t1 DROP INDEX `ς`, DROP INDEX `Σ`")
		actions := logicPlan.GetDdl().GetAlterTable().GetActions()
		require.Len(t, actions, 2)
		require.Equal(t, "ς", actions[0].GetDrop().GetName())
		require.Equal(t, "Σ", actions[1].GetDrop().GetName())
	})

	t.Run("alter visibility resolves unique catalog object", func(t *testing.T) {
		logicPlan := mustBuildAndCopy(t, newMock("Σ", "ς"), "ALTER TABLE t1 ALTER INDEX `ς` INVISIBLE")
		require.Equal(t, "ς",
			logicPlan.GetDdl().GetAlterTable().GetActions()[0].GetAlterIndex().GetIndexName())
	})
}

func TestAlterTableInplaceUsesOrderedIndexState(t *testing.T) {
	newMock := func() *MockOptimizer {
		mock := newTestOptimizer(t)
		mock.ctxt.tables["t1"].Indexes = []*plan.IndexDef{{
			IndexName:  "idx",
			Parts:      []string{"a"},
			IndexAlgo:  catalog.MoIndexDefaultAlgo.ToString(),
			TableExist: true,
		}}
		return mock
	}

	for _, sql := range []string{
		`ALTER TABLE t1 ADD INDEX fresh_idx(b), DROP INDEX fresh_idx`,
		`ALTER TABLE t1 DROP INDEX idx, ADD INDEX idx(b), DROP INDEX idx`,
	} {
		logicPlan := mustBuildAndCopy(t, newMock(), sql)
		require.Equal(t, plan.AlterTable_INPLACE,
			logicPlan.GetDdl().GetAlterTable().AlgorithmType)
	}

	_, err := buildSingleStmt(newMock(), t,
		`ALTER TABLE t1 DROP INDEX idx, DROP INDEX idx`)
	require.ErrorContains(t, err, "Can't DROP 'idx'")
}

func TestAlterTableInplaceUsesOrderedForeignKeyState(t *testing.T) {
	newMock := func() *MockOptimizer {
		mock := newTestOptimizer(t)
		mock.ctxt.tables["t1"].Cols[1].Typ = mock.ctxt.tables["t1"].Cols[0].Typ
		mock.ctxt.tables["t1"].Fkeys = []*plan.ForeignKeyDef{{
			Name:       "fk_x",
			Cols:       []uint64{1},
			ForeignTbl: 0,
		}}
		return mock
	}

	for _, sql := range []string{
		`ALTER TABLE t1 ADD CONSTRAINT fk_new FOREIGN KEY (b) REFERENCES t1(a), DROP FOREIGN KEY fk_new`,
		`ALTER TABLE t1 DROP FOREIGN KEY fk_x, ADD CONSTRAINT fk_x FOREIGN KEY (b) REFERENCES t1(a), DROP FOREIGN KEY fk_x`,
	} {
		logicPlan := mustBuildAndCopy(t, newMock(), sql)
		require.Equal(t, plan.AlterTable_INPLACE,
			logicPlan.GetDdl().GetAlterTable().AlgorithmType)
	}

	_, err := buildSingleStmt(newMock(), t,
		`ALTER TABLE t1 DROP FOREIGN KEY fk_x, DROP FOREIGN KEY fk_x`)
	require.ErrorContains(t, err, "Can't DROP 'fk_x'")
}

func TestAlterTableInplaceForeignKeysUseFinalTableName(t *testing.T) {
	for _, tc := range []struct {
		name, options, finalName, parent string
		mutations                        []string
	}{
		{"external rename first", "RENAME TO renamed, ADD CONSTRAINT fk_new FOREIGN KEY(b) REFERENCES fk_parent(a)", "renamed", "fk_parent", []string{"insert"}},
		{"external rename last", "ADD CONSTRAINT fk_new FOREIGN KEY(b) REFERENCES fk_parent(a), RENAME TO renamed", "renamed", "fk_parent", []string{"insert"}},
		{"self rename first", "RENAME TO renamed, ADD CONSTRAINT fk_new FOREIGN KEY(b) REFERENCES t1(a)", "renamed", "t1", []string{"insert"}},
		{"self rename last", "ADD CONSTRAINT fk_new FOREIGN KEY(b) REFERENCES t1(a), RENAME TO renamed", "renamed", "t1", []string{"insert"}},
		{"ordered replacement", "RENAME TO renamed, DROP FOREIGN KEY fk_old, ADD CONSTRAINT fk_old FOREIGN KEY(b) REFERENCES t1(a)", "renamed", "t1", []string{"delete", "insert"}},
		{"ordered add drop", "RENAME TO renamed, ADD CONSTRAINT fk_new FOREIGN KEY(b) REFERENCES t1(a), DROP FOREIGN KEY fk_new", "renamed", "t1", []string{"insert", "delete"}},
		{"quoted target", "RENAME TO `renamed``t1`, ADD CONSTRAINT fk_new FOREIGN KEY(b) REFERENCES t1(a)", "renamed`t1", "t1", []string{"insert"}},
		{"no rename", "ADD CONSTRAINT fk_new FOREIGN KEY(b) REFERENCES fk_parent(a)", "t1", "fk_parent", []string{"insert"}},
		{"checks disabled rename", "RENAME TO renamed, ADD CONSTRAINT fk_new FOREIGN KEY(b) REFERENCES fk_parent(a)", "renamed", "fk_parent", []string{"insert"}},
		{"checks disabled no rename", "ADD CONSTRAINT fk_new FOREIGN KEY(b) REFERENCES fk_parent(a)", "t1", "fk_parent", []string{"insert"}},
		{"no-op rename", "RENAME TO t1, ADD CONSTRAINT fk_new FOREIGN KEY(b) REFERENCES t1(a)", "t1", "t1", []string{"insert"}},
		{"trailing no-op rename", "RENAME TO renamed, ADD CONSTRAINT fk_new FOREIGN KEY(b) REFERENCES t1(a), RENAME TO t1", "renamed", "t1", []string{"insert"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := newTestOptimizer(t)
			if strings.HasPrefix(tc.name, "checks disabled") {
				originalContext := mock.ctxt
				mock.ctxt.ResolveVariableFunc = func(name string, system, global bool) (interface{}, error) {
					if name == "foreign_key_checks" {
						return int64(0), nil
					}
					return originalContext.ResolveVariable(name, system, global)
				}
			}
			table := mock.ctxt.tables["t1"]
			table.Cols[1].Typ = table.Cols[0].Typ
			table.Fkeys = []*plan.ForeignKeyDef{{Name: "fk_old", Cols: []uint64{table.Cols[1].ColId}, ForeignCols: []uint64{table.Cols[0].ColId}}}
			parent := DeepCopyTableDef(table, true)
			parent.Name, parent.TblId = "fk_parent", table.TblId+10000
			parent.Fkeys = nil
			mock.ctxt.tables[parent.Name] = parent
			mock.ctxt.objects[parent.Name] = &plan.ObjectRef{SchemaName: "tpch", ObjName: parent.Name, Obj: int64(parent.TblId)}

			logicPlan := mustBuildAndCopy(t, mock, "ALTER TABLE t1 "+tc.options)
			alter := logicPlan.GetDdl().GetAlterTable()
			require.Equal(t, plan.AlterTable_INPLACE, alter.AlgorithmType)
			require.Equal(t, "t1", alter.TableDef.Name, "execution must still open the original relation")
			require.Equal(t, "t1", table.Name)
			require.Len(t, table.Fkeys, 1, "planning must not mutate catalog state")
			if strings.HasPrefix(tc.name, "checks disabled") {
				require.Empty(t, alter.DetectSqls, "FK catalog updates must survive without historical-row detection")
			} else {
				require.Len(t, alter.DetectSqls, 1)
				finalIdent := "`tpch`.`" + strings.ReplaceAll(tc.finalName, "`", "``") + "`"
				require.Contains(t, alter.DetectSqls[0], "from "+finalIdent)
				if tc.finalName != "t1" {
					require.NotContains(t, alter.DetectSqls[0], "`tpch`.`t1`")
				}
				if tc.parent == "t1" {
					require.Equal(t, 2, strings.Count(alter.DetectSqls[0], "from "+finalIdent))
				} else {
					require.Contains(t, alter.DetectSqls[0], "from `tpch`.`fk_parent`")
				}
				parsed := mustParseStmt(t, t.Context(), alter.DetectSqls[0])
				parsed.Free()
			}
			for _, action := range alter.Actions {
				if fk := action.GetAddFk(); fk != nil {
					require.Equal(t, tc.parent, fk.TableName, "declaration binding retains its original parent")
				}
			}
			updates := alter.UpdateFkSqls
			want := len(tc.mutations)
			if tc.finalName != "t1" {
				want += 2
			}
			require.Len(t, updates, want)
			for i, mutation := range tc.mutations {
				require.True(t, strings.HasPrefix(updates[i], mutation), updates[i])
			}
			if tc.finalName != "t1" {
				require.Contains(t, updates[want-2], "set table_name = ")
				require.Contains(t, updates[want-1], "set refer_table_name = ")
			}
		})
	}
}

func TestForeignKeyConstraintNameIsCaseInsensitiveAcrossLifecycle(t *testing.T) {
	newMock := func() *MockOptimizer {
		mock := newTestOptimizer(t)
		mock.ctxt.tables["t1"].Cols[1].Typ = mock.ctxt.tables["t1"].Cols[0].Typ
		return mock
	}

	logicPlan, err := buildSingleStmt(newMock(), t,
		`ALTER TABLE t1 ADD CONSTRAINT MixedFK FOREIGN KEY (b) REFERENCES t1(a), DROP FOREIGN KEY MixedFK`)
	require.NoError(t, err)
	require.Equal(t, "mixedfk",
		logicPlan.GetDdl().GetAlterTable().GetActions()[0].GetAddFk().GetFkey().GetName())
	require.Equal(t, "mixedfk",
		logicPlan.GetDdl().GetAlterTable().GetActions()[1].GetDrop().GetName())

	_, err = buildSingleStmt(newMock(), t,
		`ALTER TABLE t1 ADD CONSTRAINT MixedFK FOREIGN KEY (b) REFERENCES t1(a), ADD CONSTRAINT mixedfk FOREIGN KEY (b) REFERENCES t1(a)`)
	require.ErrorContains(t, err, "Duplicate foreign key constraint name 'mixedfk'")

	_, err = buildSingleStmt(newTestOptimizer(t), t,
		`CREATE TABLE child_fk_case (
			a BIGINT,
			b BIGINT,
			CONSTRAINT MixedFK FOREIGN KEY (a) REFERENCES t1(a),
			CONSTRAINT mixedfk FOREIGN KEY (b) REFERENCES t1(a)
		)`)
	require.ErrorContains(t, err, "duplicate fk name mixedfk")
}

func TestAlterTableInplaceUsesOrderedSelfForeignKeyDependencies(t *testing.T) {
	newMock := func(withUniqueIndex, withForeignKey bool) *MockOptimizer {
		mock := newTestOptimizer(t)
		tableDef := mock.ctxt.tables["t1"]
		tableDef.TblId = 100
		tableDef.Cols[1].Typ = tableDef.Cols[0].Typ
		if withUniqueIndex {
			tableDef.Indexes = []*plan.IndexDef{{
				IndexName:  "idx_b",
				Parts:      []string{"b"},
				Unique:     true,
				IndexAlgo:  catalog.MoIndexDefaultAlgo.ToString(),
				TableExist: true,
			}}
		}
		if withForeignKey {
			tableDef.Fkeys = []*plan.ForeignKeyDef{{
				Name:                "fk_old",
				Cols:                []uint64{tableDef.Cols[0].ColId},
				ForeignTbl:          0,
				ForeignCols:         []uint64{tableDef.Cols[1].ColId},
				ReferencedIndexName: "idx_b",
			}}
			tableDef.RefChildTbls = []uint64{0}
		}
		return mock
	}

	logicPlan, err := buildSingleStmt(newMock(false, false), t,
		`ALTER TABLE t1 ADD CONSTRAINT fk_new FOREIGN KEY (b) REFERENCES t1(a)`)
	require.NoError(t, err)
	alter := logicPlan.GetDdl().GetAlterTable()
	require.Equal(t, plan.AlterTable_INPLACE, alter.AlgorithmType)
	require.Len(t, alter.UpdateFkSqls, 1,
		"INPLACE self-references must persist their catalog row")
	require.Contains(t, alter.UpdateFkSqls[0], "'fk_new'")

	failedMock := newMock(true, false)
	_, err = buildSingleStmt(failedMock, t, `ALTER TABLE t1
		ADD CONSTRAINT fk_new FOREIGN KEY (a) REFERENCES t1(b),
		DROP INDEX idx_b`)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrDropIndexNeededInForeignKey), err.Error())
	require.Empty(t, failedMock.ctxt.tables["t1"].Fkeys)
	require.Equal(t, "idx_b", failedMock.ctxt.tables["t1"].Indexes[0].IndexName)

	logicPlan = mustBuildAndCopy(t, newMock(true, true), `ALTER TABLE t1
		DROP FOREIGN KEY fk_old,
		DROP INDEX idx_b`)
	require.Len(t, logicPlan.GetDdl().GetAlterTable().GetActions(), 2)

	logicPlan = mustBuildAndCopy(t, newMock(true, false), `ALTER TABLE t1
		ADD CONSTRAINT fk_new FOREIGN KEY (a) REFERENCES t1(b),
		DROP FOREIGN KEY fk_new,
		DROP INDEX idx_b`)
	require.Len(t, logicPlan.GetDdl().GetAlterTable().GetActions(), 3)

	logicPlan = mustBuildAndCopy(t, newMock(false, false), `ALTER TABLE t1
		ADD UNIQUE KEY idx_b(b),
		ADD CONSTRAINT fk_new FOREIGN KEY (a) REFERENCES t1(b)`)
	require.Len(t, logicPlan.GetDdl().GetAlterTable().GetActions(), 2)
	require.Equal(t, "idx_b",
		logicPlan.GetDdl().GetAlterTable().GetActions()[1].GetAddFk().GetFkey().GetReferencedIndexName())

	_, err = buildSingleStmt(newMock(true, false), t, `ALTER TABLE t1
		DROP INDEX idx_b,
		ADD CONSTRAINT fk_new FOREIGN KEY (a) REFERENCES t1(b)`)
	require.ErrorContains(t, err, "failed to add the foreign key constraint")
}

func TestAlterTableInplaceSelfForeignKeyPersistsCompositeCatalogRows(t *testing.T) {
	mock := newTestOptimizer(t)
	tableDef := mock.ctxt.tables["t1"]
	intType := tableDef.Cols[0].Typ
	tableDef.Cols[1].Typ = intType
	tableDef.Cols = append(tableDef.Cols,
		&ColDef{ColId: 2, Name: "c", Typ: intType},
		&ColDef{ColId: 3, Name: "d", Typ: intType},
	)
	tableDef.Pkey = &plan.PrimaryKeyDef{Names: []string{"a", "b"}}

	logicPlan := mustBuildAndCopy(t, mock, `ALTER TABLE t1
		ADD CONSTRAINT fk_composite FOREIGN KEY (c, d) REFERENCES t1(a, b)`)
	alter := logicPlan.GetDdl().GetAlterTable()
	require.Equal(t, plan.AlterTable_INPLACE, alter.AlgorithmType)
	require.Len(t, alter.UpdateFkSqls, 1)
	insert := alter.UpdateFkSqls[0]
	require.Contains(t, insert, "'fk_composite'")
	require.Contains(t, insert, "'b'")
	require.Contains(t, insert, "'c'")
	require.Contains(t, insert, "'d'")
	require.Contains(t, insert, "'a'")
	require.Equal(t, 2, strings.Count(insert, "'fk_composite'"),
		"one catalog row is written for each composite FK column")
}

func TestAlterTableInplaceUsesEvolvingIndexesForEngineConflicts(t *testing.T) {
	mock := newTestOptimizer(t)
	mock.ctxt.ResolveVariableFunc = func(name string, _, _ bool) (interface{}, error) {
		if name == "experimental_fulltext2_index" {
			return int64(1), nil
		}
		return nil, nil
	}
	mock.ctxt.tables["t1"].Cols[1].Typ.Id = int32(types.T_text)
	mock.ctxt.tables["t1"].Indexes = []*plan.IndexDef{{
		IndexName:  "ft",
		Parts:      []string{"b"},
		IndexAlgo:  catalog.MOIndexFullTextAlgo.ToString(),
		TableExist: true,
	}}

	logicPlan := mustBuildAndCopy(t, mock, `ALTER TABLE t1 DROP INDEX ft, ADD FULLTEXT2 ft(b)`)
	require.Equal(t, plan.AlterTable_INPLACE,
		logicPlan.GetDdl().GetAlterTable().AlgorithmType)
}

func TestAlterTableCopyDoesNotSkipDedupForSameNamePrimaryKeyReplacement(t *testing.T) {
	mock := newTestOptimizer(t)
	// Match the type metadata produced by ADD COLUMN so the only difference is
	// the source-column identity. A name/type comparison alone must not prove
	// that the replacement key is copied from the old key.
	tableDef := mock.ctxt.tablesByQualifiedName[mockQualifiedTableName("constraint_test", "t1")]
	tableDef.Cols[0].Typ.NotNullable = false
	tableDef.Cols[0].Typ.Width = 64
	tableDef.Cols[0].Typ.Scale = -1
	logicPlan := mustBuildAndCopy(t, mock, `ALTER TABLE constraint_test.t1 DROP COLUMN a, ADD COLUMN a BIGINT NOT NULL DEFAULT 0 PRIMARY KEY;`)

	alter := logicPlan.GetDdl().GetAlterTable()
	require.NotNil(t, alter)
	require.NotNil(t, alter.Options)
	oldCol := FindColumn(alter.TableDef.Cols, "a")
	newCol := FindColumn(alter.CopyTableDef.Cols, "a")
	require.NotNil(t, oldCol)
	require.NotNil(t, newCol)
	require.Equal(t, oldCol.Typ, newCol.Typ)
	require.NotEqual(t, oldCol.ColId, newCol.ColId)
	_, inherited := alter.ChangeTblColIdMap[oldCol.ColId]
	require.False(t, inherited)
	assert.False(t, alter.Options.SkipPkDedup)
}

func TestAlterTableCopyPreservesExistingColumnIdentity(t *testing.T) {
	for _, tc := range []struct {
		sql              string
		finalName        string
		expectsChangeMap bool
	}{
		{`ALTER TABLE t1 ALGORITHM=COPY, MODIFY COLUMN b VARCHAR(20);`, "b", true},
		{`ALTER TABLE t1 RENAME COLUMN b TO bb;`, "bb", false},
		{`ALTER TABLE t1 ALGORITHM=COPY, RENAME COLUMN b TO bb, MODIFY COLUMN a BIGINT;`, "bb", true},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			logicPlan, err := buildSingleStmt(newTestOptimizer(t), t, tc.sql)
			assert.NoError(t, err)

			alter := logicPlan.GetDdl().GetAlterTable()
			oldCol := FindColumn(alter.TableDef.Cols, "b")
			newCol := FindColumn(alter.CopyTableDef.Cols, tc.finalName)
			if assert.NotNil(t, oldCol) && assert.NotNil(t, newCol) {
				assert.Equal(t, oldCol.ColId, newCol.ColId)
				assert.Equal(t, oldCol.Seqnum, newCol.Seqnum)
				if tc.expectsChangeMap {
					mapped, ok := alter.ChangeTblColIdMap[oldCol.ColId]
					if assert.True(t, ok, "change map: %#v", alter.ChangeTblColIdMap) {
						assert.Equal(t, tc.finalName, mapped.Name)
					}
				}
			}
		})
	}
}

func TestAlterTableCopyPreservesInvisibleIndex(t *testing.T) {
	mock := NewMockOptimizer(nil)
	tableDef := mock.ctxt.tables["t1"]
	tableDef.TblId = 272464
	tableDef.Indexes = []*plan.IndexDef{
		{
			IndexName:      "idx_visible",
			Parts:          []string{"b", catalog.CreateAlias("a")},
			IndexAlgo:      catalog.MoIndexDefaultAlgo.ToString(),
			IndexTableName: "__mo_index_idx_visible",
			TableExist:     true,
			// Legacy default-visible IndexDefs carry the false proto3 zero value.
			Visible: false,
		},
		{
			IndexName:      "idx_invisible",
			Parts:          []string{"b", catalog.CreateAlias("a")},
			IndexAlgo:      catalog.MoIndexDefaultAlgo.ToString(),
			IndexTableName: "__mo_index_idx_invisible",
			TableExist:     true,
			Visible:        false,
		},
	}

	proc := testutil.NewProc(t)
	proc.ReplaceTopCtx(defines.AttachAccountId(context.Background(), catalog.System_Account))
	mock.ctxt.GetProcessFunc = func() *process.Process { return proc }
	setPlanTestGlobalVariable(t, proc.GetService(), moruntime.InternalSQLExecutor,
		executor.NewMemExecutor(func(sql string) (executor.Result, error) {
			require.Equal(t,
				"SELECT name, is_visible FROM mo_catalog.mo_indexes WHERE table_id = 272464",
				sql,
			)
			result := executor.NewMemResult(
				[]types.Type{types.T_varchar.ToType(), types.T_int8.ToType()}, proc.Mp(),
			)
			result.NewBatchWithRowCount(2)
			require.NoError(t, executor.AppendStringRows(result, 0,
				[]string{"idx_visible", "idx_invisible"}))
			require.NoError(t, executor.AppendFixedRows(result, 1, []int8{1, 0}))
			return result.GetResult(), nil
		}),
	)

	logicPlan := mustBuildAndCopy(t, mock, "ALTER TABLE t1 ADD COLUMN added_col INT")

	alter := logicPlan.GetDdl().GetAlterTable()
	require.Len(t, alter.CopyTableDef.Indexes, 2)
	require.True(t, alter.CopyTableDef.Indexes[0].Visible)
	require.False(t, alter.CopyTableDef.Indexes[1].Visible)
	require.NotContains(t, alter.CreateTmpTableSql, "KEY `idx_visible` (`b`) INVISIBLE")
	require.Contains(t, alter.CreateTmpTableSql, "KEY `idx_invisible` (`b`) INVISIBLE")
}

func TestReconcileIndexVisibilityPropagatesCatalogError(t *testing.T) {
	mock := NewMockOptimizer(nil)
	proc := testutil.NewProc(t)
	proc.ReplaceTopCtx(defines.AttachAccountId(context.Background(), catalog.System_Account))
	mock.ctxt.GetProcessFunc = func() *process.Process { return proc }

	lookupErr := moerr.NewInternalErrorNoCtx("index visibility lookup failed")
	setPlanTestGlobalVariable(t, proc.GetService(), moruntime.InternalSQLExecutor,
		executor.NewMemExecutor(func(string) (executor.Result, error) {
			return executor.Result{}, lookupErr
		}),
	)

	err := reconcileIndexVisibility(&mock.ctxt, 272464, &TableDef{
		Indexes: []*plan.IndexDef{{IndexName: "idx_a"}},
	}, nil)
	require.ErrorIs(t, err, lookupErr)
}

func TestReconcileIndexVisibilityRejectsMissingMetadata(t *testing.T) {
	mock := NewMockOptimizer(nil)
	proc := testutil.NewProc(t)
	proc.ReplaceTopCtx(defines.AttachAccountId(context.Background(), catalog.System_Account))
	mock.ctxt.GetProcessFunc = func() *process.Process { return proc }

	setPlanTestGlobalVariable(t, proc.GetService(), moruntime.InternalSQLExecutor,
		executor.NewMemExecutor(func(string) (executor.Result, error) {
			result := executor.NewMemResult(
				[]types.Type{types.T_varchar.ToType(), types.T_int8.ToType()}, proc.Mp(),
			)
			result.NewBatchWithRowCount(1)
			require.NoError(t, executor.AppendStringRows(result, 0, []string{"idx_present"}))
			require.NoError(t, executor.AppendFixedRows(result, 1, []int8{1}))
			return result.GetResult(), nil
		}),
	)

	tableDef := &TableDef{Indexes: []*plan.IndexDef{
		{IndexName: "idx_present", Visible: false},
		{IndexName: "idx_missing"},
	}}
	err := reconcileIndexVisibility(&mock.ctxt, 272464, tableDef, nil)
	require.ErrorContains(t, err, "missing visibility metadata for index \"idx_missing\" on table 272464")
	_, isSet := catalog.GetIndexVisibility(tableDef.Indexes[0])
	require.False(t, isSet, "incomplete metadata must not partially update the source definition")
}

func TestTableDefWithIndexVisibilityOverridesStaleMarkerOnCopy(t *testing.T) {
	mock := NewMockOptimizer(nil)
	proc := testutil.NewProc(t)
	proc.ReplaceTopCtx(defines.AttachAccountId(context.Background(), catalog.System_Account))
	mock.ctxt.GetProcessFunc = func() *process.Process { return proc }
	setPlanTestGlobalVariable(t, proc.GetService(), moruntime.InternalSQLExecutor,
		executor.NewMemExecutor(func(string) (executor.Result, error) {
			result := executor.NewMemResult(
				[]types.Type{types.T_varchar.ToType(), types.T_int8.ToType()}, proc.Mp(),
			)
			result.NewBatchWithRowCount(1)
			require.NoError(t, executor.AppendStringRows(result, 0, []string{"idx_visibility"}))
			require.NoError(t, executor.AppendFixedRows(result, 1, []int8{0}))
			return result.GetResult(), nil
		}),
	)
	tableDef := &TableDef{Indexes: []*plan.IndexDef{{IndexName: "idx_visibility"}}}
	catalog.SetIndexVisibility(tableDef.Indexes[0], true)

	reconciled, err := TableDefWithIndexVisibility(&mock.ctxt, 272464, tableDef)
	require.NoError(t, err)
	visible, isSet := catalog.GetIndexVisibility(reconciled.Indexes[0])
	require.True(t, isSet)
	require.False(t, visible)
	visible, isSet = catalog.GetIndexVisibility(tableDef.Indexes[0])
	require.True(t, isSet)
	require.True(t, visible)
}

func TestBuildShowCreateTableReconcilesLegacyIndexVisibility(t *testing.T) {
	mock := NewMockOptimizer(nil)
	proc := testutil.NewProc(t)
	proc.ReplaceTopCtx(defines.AttachAccountId(context.Background(), catalog.System_Account))
	mock.ctxt.GetProcessFunc = func() *process.Process { return proc }
	setPlanTestGlobalVariable(t, proc.GetService(), moruntime.InternalSQLExecutor,
		executor.NewMemExecutor(func(sql string) (executor.Result, error) {
			require.Equal(t,
				"SELECT name, is_visible FROM mo_catalog.mo_indexes WHERE table_id = 272464", sql)
			result := executor.NewMemResult(
				[]types.Type{types.T_varchar.ToType(), types.T_int8.ToType()}, proc.Mp(),
			)
			result.NewBatchWithRowCount(1)
			require.NoError(t, executor.AppendStringRows(result, 0, []string{"idx_legacy_invisible"}))
			require.NoError(t, executor.AppendFixedRows(result, 1, []int8{0}))
			return result.GetResult(), nil
		}),
	)

	tableDef := DeepCopyTableDef(mock.ctxt.tables["t1"], true)
	tableDef.TblId = 272464
	tableDef.Indexes = []*plan.IndexDef{{
		IndexName: "idx_legacy_invisible",
		Parts:     []string{"b"},
		Visible:   false,
	}}
	mock.ctxt.tables["t1"] = tableDef

	got := mustBuildAndCopy(t, mock, "SHOW CREATE TABLE t1")
	var createSQL string
	require.True(t, queryContainsExpr(got.GetQuery(), func(expr *plan.Expr) bool {
		lit, ok := expr.GetLit().GetValue().(*plan.Literal_Sval)
		if ok && strings.HasPrefix(lit.Sval, "CREATE TABLE") {
			createSQL = lit.Sval
			return true
		}
		return false
	}))
	require.Contains(t, createSQL, "KEY `idx_legacy_invisible` (`b`) INVISIBLE")
	_, isSet := catalog.GetIndexVisibility(tableDef.Indexes[0])
	require.False(t, isSet)
}

func TestReconcileIndexVisibilityUsesFixedVisibleSystemDatabase(t *testing.T) {
	mock := NewMockOptimizer(nil)
	tableDef := &TableDef{
		TblId:  272395,
		DbName: catalog.MOTaskDB,
		Indexes: []*plan.IndexDef{{
			IndexName: "uk_task_name_account",
			Visible:   false,
		}},
	}

	require.NoError(t, reconcileIndexVisibility(&mock.ctxt, tableDef.TblId, tableDef, nil))
	visible, isSet := catalog.GetIndexVisibility(tableDef.Indexes[0])
	require.True(t, isSet)
	require.True(t, visible)
}

func TestAlterTableCopyDropsEveryAdjacentIndexForDroppedColumn(t *testing.T) {
	mock := NewMockOptimizer(nil)
	const tableID = 272465
	mock.ctxt.tables["t1"].TblId = tableID
	mock.ctxt.tables["t1"].Indexes = []*plan.IndexDef{
		{
			IndexName:  "uk_b",
			Parts:      []string{"b"},
			Unique:     true,
			TableExist: true,
		},
		{
			IndexName:  "idx_b",
			Parts:      []string{"b", catalog.CreateAlias("a")},
			IndexAlgo:  catalog.MoIndexDefaultAlgo.ToString(),
			TableExist: true,
		},
	}
	proc := testutil.NewProc(t)
	proc.ReplaceTopCtx(defines.AttachAccountId(context.Background(), catalog.System_Account))
	mock.ctxt.GetProcessFunc = func() *process.Process { return proc }
	setPlanTestGlobalVariable(t, proc.GetService(), moruntime.InternalSQLExecutor,
		executor.NewMemExecutor(func(sql string) (executor.Result, error) {
			require.Equal(t,
				"SELECT name, is_visible FROM mo_catalog.mo_indexes WHERE table_id = 272465", sql)
			result := executor.NewMemResult(
				[]types.Type{types.T_varchar.ToType(), types.T_int8.ToType()}, proc.Mp(),
			)
			result.NewBatchWithRowCount(2)
			require.NoError(t, executor.AppendStringRows(result, 0, []string{"uk_b", "idx_b"}))
			require.NoError(t, executor.AppendFixedRows(result, 1, []int8{1, 1}))
			return result.GetResult(), nil
		}),
	)

	logicPlan := mustBuildAndCopy(t, mock, "ALTER TABLE t1 DROP COLUMN b")

	alter := logicPlan.GetDdl().GetAlterTable()
	require.Empty(t, alter.CopyTableDef.Indexes)
	require.NotContains(t, alter.CreateTmpTableSql, "KEY `uk_b`")
	require.NotContains(t, alter.CreateTmpTableSql, "KEY `idx_b`")
}

func TestAlterTableRejectsNonGeometrySRIDAttribute(t *testing.T) {
	mock := newTestOptimizer(t)

	tests := []namedSQL{
		{"add non-geometry srid column", "alter table t1 add column d int srid 4326;"},
		{"modify non-geometry srid column", "alter table t1 modify column b int srid 4326;"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := buildSingleStmt(mock, t, tt.sql)
			assert.ErrorContains(t, err, "SRID is only supported for GEOMETRY columns")
		})
	}
}

func TestBuildNotNullColumnValGeometry(t *testing.T) {
	tests := []struct {
		name string
		typ  plan.Type
		want string
	}{
		{
			name: "point",
			typ:  *geometryPlanType(types.T_geometry, "POINT", 0, false),
			want: "st_geomfromtext('POINT EMPTY')",
		},
		{
			name: "point with srid",
			typ:  *geometryPlanType(types.T_geometry, "POINT", 4326, true),
			want: "st_geomfromtext('POINT EMPTY', 4326)",
		},
		{
			name: "generic geometry",
			typ:  *geometryPlanType(types.T_geometry, "GEOMETRY", 0, false),
			want: "st_geomfromtext('GEOMETRYCOLLECTION EMPTY')",
		},
		{
			name: "multipolygon with srid",
			typ:  *geometryPlanType(types.T_geometry, "MULTIPOLYGON", 0, true),
			want: "st_geomfromtext('MULTIPOLYGON EMPTY', 0)",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			col := &ColDef{Name: "g", Typ: tt.typ}
			assert.Equal(t, tt.want, buildNotNullColumnVal(col))
		})
	}
}

func Test_checkChangeTypeCompatible(t *testing.T) {
	type args struct {
		ctx    context.Context
		origin *plan.Type
		to     *plan.Type
	}

	tests := []struct {
		name    string
		args    args
		wantErr assert.ErrorAssertionFunc
	}{
		{
			name: "binary to json still rejected for ddl",
			args: args{
				ctx:    context.Background(),
				origin: &plan.Type{Id: int32(types.T_binary)},
				to:     &plan.Type{Id: int32(types.T_json)},
			},
			wantErr: assert.Error,
		},
		{
			name: "varchar to json remains allowed for ddl",
			args: args{
				ctx:    context.Background(),
				origin: &plan.Type{Id: int32(types.T_varchar)},
				to:     &plan.Type{Id: int32(types.T_json)},
			},
			wantErr: assert.NoError,
		},
		{
			name: "int to json rejected for ddl despite expression cast support",
			args: args{
				ctx:    context.Background(),
				origin: &plan.Type{Id: int32(types.T_int32)},
				to:     &plan.Type{Id: int32(types.T_json)},
			},
			wantErr: assert.Error,
		},
		{
			name: "test3",
			args: args{
				ctx:    context.Background(),
				origin: &plan.Type{Id: int32(types.T_enum)},
				to:     &plan.Type{Id: int32(types.T_varchar)},
			},
			wantErr: assert.NoError,
		},
		{
			name: "test4",
			args: args{
				ctx:    context.Background(),
				origin: &plan.Type{Id: int32(types.T_varchar)},
				to:     &plan.Type{Id: int32(types.T_enum)},
			},
			wantErr: assert.NoError,
		},
		{
			name: "geometry subtype mismatch",
			args: args{
				ctx:    context.Background(),
				origin: geometryPlanType(types.T_geometry, "POINT", 0, false),
				to:     geometryPlanType(types.T_geometry, "LINESTRING", 0, false),
			},
			wantErr: assert.Error,
		},
		{
			name: "geometry generic target accepts subtype",
			args: args{
				ctx:    context.Background(),
				origin: geometryPlanType(types.T_geometry, "POINT", 0, false),
				to:     geometryPlanType(types.T_geometry, "GEOMETRY", 0, false),
			},
			wantErr: assert.NoError,
		},
		{
			name: "geometry identical subtype",
			args: args{
				ctx:    context.Background(),
				origin: geometryPlanType(types.T_geometry, "POINT", 0, false),
				to:     geometryPlanType(types.T_geometry, "POINT", 0, false),
			},
			wantErr: assert.NoError,
		},
		{
			name: "geometry srid mismatch",
			args: args{
				ctx:    context.Background(),
				origin: geometryPlanType(types.T_geometry, "POINT", 4326, true),
				to:     geometryPlanType(types.T_geometry, "POINT", 0, true),
			},
			wantErr: assert.Error,
		},
		{
			name: "geometry identical srid",
			args: args{
				ctx:    context.Background(),
				origin: geometryPlanType(types.T_geometry, "POINT", 4326, true),
				to:     geometryPlanType(types.T_geometry, "POINT", 4326, true),
			},
			wantErr: assert.NoError,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.wantErr(t, checkChangeTypeCompatible(tt.args.ctx, tt.args.origin, tt.args.to), fmt.Sprintf("checkChangeTypeCompatible(%v, %v, %v)", tt.args.ctx, tt.args.origin, tt.args.to))
		})
	}
}

func buildSingleStmt(opt Optimizer, t *testing.T, sql string) (*Plan, error) {
	statements, err := mysql.Parse(opt.CurrentContext().GetContext(), sql, 1)
	if err != nil {
		return nil, err
	}
	defer statements[0].Free()
	context := opt.CurrentContext()
	plan, err := BuildPlan(context, statements[0], false, nil)
	if plan != nil {
		testDeepCopy(plan)
	}
	return plan, err
}

// TestAlterTableVarcharLengthBumped tests the isVarcharLengthBumped function.
func TestAlterTableVarcharLengthBumped(t *testing.T) {
	tests := []struct {
		name     string
		clause   *tree.AlterTableModifyColumnClause
		tableDef *TableDef
		wantOk   bool
		wantErr  bool
	}{
		{
			name: "varchar length increased",
			clause: &tree.AlterTableModifyColumnClause{
				NewColumn: &tree.ColumnTableDef{
					Name: tree.NewUnresolvedColName("col1"),
					Type: &tree.T{
						InternalType: tree.InternalType{
							FamilyString: "varchar",
							Oid:          uint32(defines.MYSQL_TYPE_VARCHAR),
							DisplayWith:  200,
						},
					},
				},
			},
			tableDef: &TableDef{
				Cols: []*ColDef{
					{
						Name:  "col1",
						ColId: 1,
						Typ: plan.Type{
							Id:    int32(types.T_varchar),
							Width: 100,
						},
					},
				},
			},
			wantOk:  true,
			wantErr: false,
		},
		{
			name: "varchar length decreased",
			clause: &tree.AlterTableModifyColumnClause{
				NewColumn: &tree.ColumnTableDef{
					Name: tree.NewUnresolvedColName("col1"),
					Type: &tree.T{
						InternalType: tree.InternalType{
							FamilyString: "varchar",
							Oid:          uint32(defines.MYSQL_TYPE_VARCHAR),
							DisplayWith:  50,
						},
					},
				},
			},
			tableDef: &TableDef{
				Cols: []*ColDef{
					{
						Name:  "col1",
						ColId: 1,
						Typ: plan.Type{
							Id:    int32(types.T_varchar),
							Width: 100,
						},
					},
				},
			},
			wantOk:  false,
			wantErr: false,
		},
		{
			name: "column not found",
			clause: &tree.AlterTableModifyColumnClause{
				NewColumn: &tree.ColumnTableDef{
					Name: tree.NewUnresolvedColName("col_not_exist"),
					Type: &tree.T{
						InternalType: tree.InternalType{
							FamilyString: "varchar",
							Oid:          uint32(defines.MYSQL_TYPE_VARCHAR),
							DisplayWith:  200,
						},
					},
				},
			},
			tableDef: &TableDef{
				Cols: []*ColDef{
					{
						Name:  "col1",
						ColId: 1,
						Typ: plan.Type{
							Id:    int32(types.T_varchar),
							Width: 100,
						},
					},
				},
			},
			wantOk:  false,
			wantErr: true,
		},
		{
			name: "different type",
			clause: &tree.AlterTableModifyColumnClause{
				NewColumn: &tree.ColumnTableDef{
					Name: tree.NewUnresolvedColName("col1"),
					Type: &tree.T{
						InternalType: tree.InternalType{
							FamilyString: "char",
							Oid:          uint32(defines.MYSQL_TYPE_VARCHAR),
							DisplayWith:  200,
						},
					},
				},
			},
			tableDef: &TableDef{
				Cols: []*ColDef{
					{
						Name:  "col1",
						ColId: 1,
						Typ: plan.Type{
							Id:    int32(types.T_varchar),
							Width: 100,
						},
					},
				},
			},
			wantOk:  false,
			wantErr: false,
		},
		{
			name: "position changed",
			clause: &tree.AlterTableModifyColumnClause{
				NewColumn: &tree.ColumnTableDef{
					Name: tree.NewUnresolvedColName("col1"),
					Type: &tree.T{
						InternalType: tree.InternalType{
							FamilyString: "varchar",
							Oid:          uint32(defines.MYSQL_TYPE_VARCHAR),
							DisplayWith:  200,
						},
					},
				},
				Position: &tree.ColumnPosition{
					Typ:            tree.ColumnPositionAfter,
					RelativeColumn: tree.NewUnresolvedColName("col2"),
				},
			},
			tableDef: &TableDef{
				Cols: []*ColDef{
					{
						Name:  "col1",
						ColId: 1,
						Typ: plan.Type{
							Id:    int32(types.T_varchar),
							Width: 100,
						},
					},
					{
						Name:  "col2",
						ColId: 2,
						Typ: plan.Type{
							Id:    int32(types.T_varchar),
							Width: 100,
						},
					},
				},
			},
			wantOk:  false,
			wantErr: false,
		},
		{
			name: "with null attribute matching",
			clause: &tree.AlterTableModifyColumnClause{
				NewColumn: &tree.ColumnTableDef{
					Name: tree.NewUnresolvedColName("col1"),
					Type: &tree.T{
						InternalType: tree.InternalType{
							FamilyString: "varchar",
							Oid:          uint32(defines.MYSQL_TYPE_VARCHAR),
							DisplayWith:  200,
						},
					},
					Attributes: []tree.ColumnAttribute{
						&tree.AttributeNull{Is: false},
					},
				},
			},
			tableDef: &TableDef{
				Cols: []*ColDef{
					{
						Name:  "col1",
						ColId: 1,
						Typ: plan.Type{
							Id:    int32(types.T_varchar),
							Width: 100,
						},
						Default: &plan.Default{
							NullAbility: false,
						},
					},
				},
			},
			wantOk:  true,
			wantErr: false,
		},
		{
			name: "with null attribute dropped",
			clause: &tree.AlterTableModifyColumnClause{
				NewColumn: &tree.ColumnTableDef{
					Name: tree.NewUnresolvedColName("col1"),
					Type: &tree.T{
						InternalType: tree.InternalType{
							FamilyString: "varchar",
							Oid:          uint32(defines.MYSQL_TYPE_VARCHAR),
							DisplayWith:  200,
						},
					},
					Attributes: []tree.ColumnAttribute{
						&tree.AttributeNull{Is: true},
					},
				},
			},
			tableDef: &TableDef{
				Cols: []*ColDef{
					{
						Name:  "col1",
						ColId: 1,
						Typ: plan.Type{
							Id:    int32(types.T_varchar),
							Width: 100,
						},
						Default: &plan.Default{
							NullAbility: false,
						},
					},
				},
			},
			wantOk:  true,
			wantErr: false,
		},

		{
			name: "with null attribute add not null",
			clause: &tree.AlterTableModifyColumnClause{
				NewColumn: &tree.ColumnTableDef{
					Name: tree.NewUnresolvedColName("col1"),
					Type: &tree.T{
						InternalType: tree.InternalType{
							FamilyString: "varchar",
							Oid:          uint32(defines.MYSQL_TYPE_VARCHAR),
							DisplayWith:  200,
						},
					},
					Attributes: []tree.ColumnAttribute{
						&tree.AttributeNull{Is: false},
					},
				},
			},
			tableDef: &TableDef{
				Cols: []*ColDef{
					{
						Name:  "col1",
						ColId: 1,
						Typ: plan.Type{
							Id:    int32(types.T_varchar),
							Width: 100,
						},
						Default: &plan.Default{
							NullAbility: true,
						},
					},
				},
			},
			wantOk:  false,
			wantErr: false,
		},

		{
			name: "with comment or default attributes",
			clause: &tree.AlterTableModifyColumnClause{
				NewColumn: &tree.ColumnTableDef{
					Name: tree.NewUnresolvedColName("col1"),
					Type: &tree.T{
						InternalType: tree.InternalType{
							FamilyString: "varchar",
							Oid:          uint32(defines.MYSQL_TYPE_VARCHAR),
							DisplayWith:  200,
						},
					},
					Attributes: []tree.ColumnAttribute{
						&tree.AttributeComment{
							CMT: tree.NewStrVal("default value: test"),
						},
						&tree.AttributeDefault{
							Expr: tree.NewStrVal("test"),
						},
					},
				},
			},
			tableDef: &TableDef{
				Cols: []*ColDef{
					{
						Name:  "col1",
						ColId: 1,
						Typ: plan.Type{
							Id:    int32(types.T_varchar),
							Width: 100,
						},
						Default: &plan.Default{
							NullAbility: true,
						},
					},
				},
			},
			wantOk:  true,
			wantErr: false,
		},

		{
			name: "with on update attribute",
			clause: &tree.AlterTableModifyColumnClause{
				NewColumn: &tree.ColumnTableDef{
					Name: tree.NewUnresolvedColName("col1"),
					Type: &tree.T{
						InternalType: tree.InternalType{
							FamilyString: "varchar",
							Oid:          uint32(defines.MYSQL_TYPE_VARCHAR),
							DisplayWith:  200,
						},
					},
					Attributes: []tree.ColumnAttribute{
						&tree.AttributeOnUpdate{
							Expr: tree.NewStrVal("CURRENT_TIMESTAMP"),
						},
					},
				},
			},
			tableDef: &TableDef{
				Cols: []*ColDef{
					{
						Name:  "col1",
						ColId: 1,
						Typ: plan.Type{
							Id:    int32(types.T_varchar),
							Width: 100,
						},
						Default: &plan.Default{
							NullAbility: true,
						},
						OnUpdate: &plan.OnUpdate{
							OriginString: "CURRENT_TIMESTAMP",
						},
					},
				},
			},
			wantOk:  true,
			wantErr: false,
		},

		{
			name: "with key attribute",
			clause: &tree.AlterTableModifyColumnClause{
				NewColumn: &tree.ColumnTableDef{
					Name: tree.NewUnresolvedColName("col1"),
					Type: &tree.T{
						InternalType: tree.InternalType{
							FamilyString: "varchar",
							Oid:          uint32(defines.MYSQL_TYPE_VARCHAR),
							DisplayWith:  200,
						},
					},
					Attributes: []tree.ColumnAttribute{
						&tree.AttributeNull{Is: true},
						&tree.AttributeKey{},
					},
				},
			},
			tableDef: &TableDef{
				Cols: []*ColDef{
					{
						Name:  "col1",
						ColId: 1,
						Typ: plan.Type{
							Id:    int32(types.T_varchar),
							Width: 100,
						},
						Default: &plan.Default{
							NullAbility: true,
						},
					},
				},
			},
			wantOk:  false,
			wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			ok, err := isInplaceModifyColumn(ctx, tt.clause, tt.tableDef)
			if (err != nil) != tt.wantErr {
				t.Errorf("isVarcharLengthBumped() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if ok != tt.wantOk {
				t.Errorf("isVarcharLengthBumped() = %v, want %v", ok, tt.wantOk)
			}
		})
	}
}

func TestAlterTableAlgorithmValidation(t *testing.T) {
	mock := newTestOptimizer(t)

	t.Run("COPY with matching ALGORITHM", func(t *testing.T) {
		sqls := []string{
			`ALTER TABLE t1 ALGORITHM=COPY, ADD COLUMN x INT;`,
			`ALTER TABLE t1 ALGORITHM=DEFAULT, ADD COLUMN x INT;`,
		}
		runTestShouldPass(mock, t, sqls, false, false)
	})

	t.Run("COPY with conflicting ALGORITHM", func(t *testing.T) {
		sqls := []string{
			`ALTER TABLE t1 ALGORITHM=INPLACE, ADD COLUMN x INT;`,
			`ALTER TABLE t1 ALGORITHM=INSTANT, DROP COLUMN b;`,
		}
		runTestShouldError(mock, t, sqls)
	})

	t.Run("INPLACE-eligible operations accept ALGORITHM=INPLACE and ALGORITHM=INSTANT", func(t *testing.T) {
		sqls := []string{
			`ALTER TABLE t1 ALGORITHM=INPLACE, ADD INDEX idx_a(a);`,
			`ALTER TABLE t1 ALGORITHM=INSTANT, ADD INDEX idx_a(a);`,
			`ALTER TABLE t1 ALGORITHM=DEFAULT, ADD INDEX idx_a(a);`,
		}
		runTestShouldPass(mock, t, sqls, false, false)
	})

	t.Run("INPLACE-eligible operations accept explicit ALGORITHM=COPY", func(t *testing.T) {
		runTestShouldPass(mock, t, []string{
			`ALTER TABLE t1 ALGORITHM=COPY, ADD INDEX idx_a(a);`,
		}, false, false)
	})

	t.Run("COPY with LOCK=NONE", func(t *testing.T) {
		sqls := []string{
			`ALTER TABLE t1 LOCK=NONE, ADD COLUMN x INT;`,
		}
		runTestShouldError(mock, t, sqls)
	})

	t.Run("COPY with LOCK=SHARED/EXCLUSIVE", func(t *testing.T) {
		sqls := []string{
			`ALTER TABLE t1 LOCK=SHARED, ADD COLUMN x INT;`,
			`ALTER TABLE t1 LOCK=EXCLUSIVE, ADD COLUMN x INT;`,
		}
		runTestShouldPass(mock, t, sqls, false, false)
	})

	t.Run("ALGORITHM conflict takes priority over LOCK", func(t *testing.T) {
		_, err := buildSingleStmt(mock, t,
			`ALTER TABLE t1 ALGORITHM=INPLACE, LOCK=NONE, ADD COLUMN x INT;`)
		assert.ErrorContains(t, err, "ALGORITHM")
	})

	t.Run("repeated ALGORITHM hints on INPLACE operation, last hint wins", func(t *testing.T) {
		// Multiple ALGORITHM clauses on an INPLACE-capable ADD INDEX:
		// the last hint determines the final algorithm.
		sqls := []string{
			`ALTER TABLE t1 ALGORITHM=COPY, ALGORITHM=INPLACE, ADD INDEX idx_a(a);`,
			`ALTER TABLE t1 ALGORITHM=INSTANT, ALGORITHM=INPLACE, ADD INDEX idx_a(a);`,
			`ALTER TABLE t1 ALGORITHM=INPLACE, ALGORITHM=DEFAULT, ADD INDEX idx_a(a);`,
		}
		runTestShouldPass(mock, t, sqls, false, false)
	})

	t.Run("repeated ALGORITHM hints on INPLACE operation, last hint COPY accepted", func(t *testing.T) {
		runTestShouldPass(mock, t, []string{
			`ALTER TABLE t1 ALGORITHM=INPLACE, ALGORITHM=COPY, ADD INDEX idx_a(a);`,
		}, false, false)
	})

	t.Run("repeated ALGORITHM hints on COPY-required operation, non-COPY rejected", func(t *testing.T) {
		// ADD COLUMN requires COPY. All non-COPY hints are rejected against
		// the stable requiredAlgorithm, regardless of what prior hints set.
		sqls := []string{
			`ALTER TABLE t1 ALGORITHM=INSTANT, ALGORITHM=INPLACE, ADD COLUMN x INT;`,
			`ALTER TABLE t1 ALGORITHM=INPLACE, ALGORITHM=COPY, ADD COLUMN x INT;`,
			`ALTER TABLE t1 ALGORITHM=COPY, ALGORITHM=INSTANT, ADD COLUMN x INT;`,
		}
		runTestShouldError(mock, t, sqls)
	})

	t.Run("repeated ALGORITHM hints on COPY-required operation, all COPY passes", func(t *testing.T) {
		sqls := []string{
			`ALTER TABLE t1 ALGORITHM=COPY, ALGORITHM=COPY, ADD COLUMN x INT;`,
			`ALTER TABLE t1 ALGORITHM=DEFAULT, ALGORITHM=COPY, ADD COLUMN x INT;`,
			`ALTER TABLE t1 ALGORITHM=COPY, ALGORITHM=DEFAULT, ADD COLUMN x INT;`,
		}
		runTestShouldPass(mock, t, sqls, false, false)
	})
}

func TestAlterTableCopyAddIndex(t *testing.T) {
	tests := []struct {
		name      string
		sql       string
		indexName string
		parts     []string
		algo      string
		unique    bool
		hnsw      bool
	}{
		{
			name:      "regular index on newly added column",
			sql:       `ALTER TABLE constraint_test.t1 ADD COLUMN c BIGINT, ADD INDEX idx_c(c);`,
			indexName: "idx_c",
			parts:     []string{"c"},
		},
		{
			name:      "regular index before newly added column",
			sql:       `ALTER TABLE constraint_test.t1 ADD INDEX idx_c(c), ADD COLUMN c BIGINT;`,
			indexName: "idx_c",
			parts:     []string{"c"},
		},
		{
			name:      "anonymous regular index",
			sql:       `ALTER TABLE constraint_test.t1 ADD COLUMN c BIGINT, ADD INDEX (c);`,
			indexName: "c",
			parts:     []string{"c"},
		},
		{
			name:      "unique index on newly added stored generated column",
			sql:       `ALTER TABLE constraint_test.t1 ADD COLUMN g BIGINT GENERATED ALWAYS AS (a + 1) STORED, ADD UNIQUE INDEX uk_g(g);`,
			indexName: "uk_g",
			parts:     []string{"g"},
			unique:    true,
		},
		{
			name:      "unique index before newly added stored generated column",
			sql:       `ALTER TABLE constraint_test.t1 ADD UNIQUE INDEX uk_g(g), ADD COLUMN g BIGINT GENERATED ALWAYS AS (a + 1) STORED;`,
			indexName: "uk_g",
			parts:     []string{"g"},
			unique:    true,
		},
		{
			name:      "anonymous unique index",
			sql:       `ALTER TABLE constraint_test.t1 ADD COLUMN c BIGINT, ADD UNIQUE INDEX (c);`,
			indexName: "c",
			parts:     []string{"c"},
			unique:    true,
		},
		{
			name:      "regular index on newly added virtual generated column",
			sql:       `ALTER TABLE constraint_test.t1 ADD COLUMN g BIGINT GENERATED ALWAYS AS (a + 1) VIRTUAL, ADD INDEX idx_g(g);`,
			indexName: "idx_g",
			parts:     []string{"g"},
		},
		{
			name:      "fulltext index on newly added column",
			sql:       `ALTER TABLE constraint_test.t1 ADD COLUMN body TEXT, ADD FULLTEXT INDEX ft_body(body);`,
			indexName: "ft_body",
			parts:     []string{"body"},
			algo:      catalog.MOIndexFullTextAlgo.ToString(),
		},
		{
			name:      "fulltext index before newly added column",
			sql:       `ALTER TABLE constraint_test.t1 ADD FULLTEXT INDEX ft_body(body), ADD COLUMN body TEXT;`,
			indexName: "ft_body",
			parts:     []string{"body"},
			algo:      catalog.MOIndexFullTextAlgo.ToString(),
		},
		{
			name:      "anonymous fulltext index",
			sql:       `ALTER TABLE constraint_test.t1 ADD COLUMN body TEXT, ADD FULLTEXT INDEX (body);`,
			indexName: "body",
			parts:     []string{"body"},
			algo:      catalog.MOIndexFullTextAlgo.ToString(),
		},
		{
			name:      "hnsw index on existing column with unrelated added column",
			sql:       `ALTER TABLE constraint_test.docs_vec_raw ADD COLUMN note INT, ADD INDEX h_embedding USING HNSW (embedding) OP_TYPE 'vector_l2_ops';`,
			indexName: "h_embedding",
			parts:     []string{"embedding"},
			algo:      catalog.MoIndexHnswAlgo.ToString(),
			hnsw:      true,
		},
		{
			name:      "explicit copy index-only alter",
			sql:       `ALTER TABLE constraint_test.t1 ALGORITHM=COPY, ADD INDEX idx_b(b);`,
			indexName: "idx_b",
			parts:     []string{"b"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			mock := newTestOptimizer(t)
			if test.hnsw {
				tableDef := mock.ctxt.tablesByQualifiedName[mockQualifiedTableName("constraint_test", "docs_vec_raw")]
				tableDef.Cols[0].Typ.Id = int32(types.T_int64)
				tableDef.Pkey.CompPkeyCol.Typ.Id = int32(types.T_int64)
			}
			logicPlan := mustBuildAndCopy(t, mock, test.sql)

			alter := logicPlan.GetDdl().GetAlterTable()
			require.Equal(t, plan.AlterTable_COPY, alter.AlgorithmType)
			if test.algo == "" {
				require.NotContains(t, alter.AffectedCols, test.indexName,
					"regular indexes must not spuriously invalidate plugin indexes on same-named columns")
			} else {
				require.NotContains(t, alter.AffectedCols, test.indexName,
					"plugin index identity must not be mixed into the affected-column namespace")
			}
			require.NotNil(t, alter.Options)
			require.Equal(t, test.algo != "", alter.Options.NewPluginIndexes[test.indexName],
				"only a newly added plugin index needs a post-copy rebuild marker")

			var copiedDefs []*plan.IndexDef
			for _, indexDef := range alter.CopyTableDef.Indexes {
				if indexDef.IndexName == test.indexName {
					copiedDefs = append(copiedDefs, indexDef)
				}
			}
			require.NotEmpty(t, copiedDefs)
			for _, indexDef := range copiedDefs {
				require.GreaterOrEqual(t, len(indexDef.Parts), len(test.parts))
				require.Equal(t, test.parts, indexDef.Parts[:len(test.parts)])
				require.Equal(t, test.unique, indexDef.Unique)
				if test.algo != "" {
					require.Equal(t, test.algo, indexDef.IndexAlgo)
				}
			}

			var actionDefs []*plan.IndexDef
			for _, action := range alter.Actions {
				if addIndex := action.GetAddIndex(); addIndex != nil {
					actionDefs = append(actionDefs, addIndex.IndexInfo.TableDef.Indexes...)
				}
			}
			require.Len(t, actionDefs, len(copiedDefs))
			for _, indexDef := range actionDefs {
				require.Equal(t, test.indexName, indexDef.IndexName)
			}
		})
	}
}

func TestAlterTableCopyNewUniqueIndexKeepsDedup(t *testing.T) {
	logicPlan := mustBuildAndCopy(t, newTestOptimizer(t), `ALTER TABLE constraint_test.t1 ADD COLUMN c INT, ADD UNIQUE INDEX uk_b(b);`)

	alter := logicPlan.GetDdl().GetAlterTable()
	require.Equal(t, plan.AlterTable_COPY, alter.AlgorithmType)
	require.NotNil(t, alter.Options)
	require.False(t, alter.Options.SkipUniqueIdxDedup["uk_b"],
		"a new UNIQUE index must validate copied rows for duplicates")
}

func TestAlterTableCopyAddIndexRejectsDuplicateName(t *testing.T) {
	_, err := buildSingleStmt(newTestOptimizer(t), t,
		`ALTER TABLE constraint_test.t1 ADD COLUMN c INT, ADD INDEX idx_c(c), ADD INDEX IDX_C(c);`)
	require.Error(t, err)
	require.Contains(t, strings.ToLower(err.Error()), "duplicate key")
}

func TestAlterTableCopyAddIndexRejectsUnknownColumn(t *testing.T) {
	for _, sql := range []string{
		`ALTER TABLE constraint_test.t1 ADD COLUMN c INT, ADD INDEX idx_missing(missing);`,
		`ALTER TABLE constraint_test.t1 ADD COLUMN c INT, ADD UNIQUE INDEX uk_missing(missing);`,
		`ALTER TABLE constraint_test.t1 ADD COLUMN c INT, ADD FULLTEXT INDEX ft_missing(missing);`,
	} {
		_, err := buildSingleStmt(newTestOptimizer(t), t, sql)
		require.ErrorContains(t, err, "missing")
	}
}

func TestAlterTemporaryTablePlan(t *testing.T) {
	for _, tc := range []struct {
		option string
		copy   bool
	}{
		{"ADD COLUMN extra INT DEFAULT 7", true},
		{"ADD COLUMN extra INT DEFAULT 7, ADD INDEX idx_v(v)", true},
		{"DROP COLUMN v", true},
		{"MODIFY COLUMN v BIGINT", true},
		{"RENAME COLUMN v TO value_col", false},
		{"RENAME TO renamed", false},
	} {
		t.Run(tc.option, func(t *testing.T) {
			mock := newAutoIncrementAlterOptimizer(t)
			source := mock.ctxt.tables["auto_incr_t"]
			source.IsTemporary = true
			source.TableType = catalog.SystemTemporaryTable
			source.Name = "__mo_tmp_physical_source"
			p := mustBuildAndCopy(t, mock, "ALTER TABLE constraint_test.auto_incr_t "+tc.option)
			alter := p.GetDdl().GetAlterTable()
			require.True(t, alter.TableDef.IsTemporary)
			require.Equal(t, "auto_incr_t", alter.TableDef.Name)
			require.Equal(t, "__mo_tmp_physical_source", source.Name, "planner must not mutate resolved metadata")
			if tc.copy {
				require.Equal(t, plan.AlterTable_COPY, alter.AlgorithmType)
				require.Contains(t, alter.CreateTmpTableSql, "CREATE TEMPORARY TABLE")
				require.LessOrEqual(t, len(alter.CopyTableDef.Name), 64)
				require.Contains(t, alter.InsertTmpDataSql, "`auto_incr_t`")
			} else {
				require.Equal(t, plan.AlterTable_INPLACE, alter.AlgorithmType)
			}
		})
	}
}

func TestAlterTemporaryTableKeepsUnsupportedColumnOperationsClosed(t *testing.T) {
	mock := newAutoIncrementAlterOptimizer(t)
	source := mock.ctxt.tables["auto_incr_t"]
	source.IsTemporary = true
	source.TableType = catalog.SystemTemporaryTable

	_, err := buildSingleStmt(mock, t,
		"ALTER TABLE constraint_test.auto_incr_t CHANGE COLUMN v value_col BIGINT")
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNYI), "%v", err)
}

func TestAlterTemporaryTableRenameDestination(t *testing.T) {
	for _, temporaryDestination := range []bool{false, true} {
		t.Run(fmt.Sprintf("temporary=%v", temporaryDestination), func(t *testing.T) {
			mock := newAutoIncrementAlterOptimizer(t)
			source := mock.ctxt.tables["auto_incr_t"]
			source.IsTemporary = true
			source.TableType = catalog.SystemTemporaryTable
			destination := DeepCopyTableDef(source, true)
			destination.Name = "destination"
			destination.IsTemporary = temporaryDestination
			mock.ctxt.tables["destination"] = destination
			mock.ctxt.objects["destination"] = &ObjectRef{SchemaName: "constraint_test", ObjName: "destination"}
			p, err := buildSingleStmt(mock, t, "ALTER TABLE constraint_test.auto_incr_t RENAME TO destination")
			if temporaryDestination {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrTableAlreadyExists), "%v", err)
			} else {
				require.NoError(t, err)
				require.Equal(t, "destination", p.GetDdl().GetAlterTable().Actions[0].GetAlterName().NewName)
				require.Empty(t, p.GetDdl().GetAlterTable().UpdateFkSqls)
			}
		})
	}
}

func TestVersionedIndexMutationClassification(t *testing.T) {
	indexedColumn := func(attributes ...tree.ColumnAttribute) *tree.ColumnTableDef {
		return &tree.ColumnTableDef{Attributes: attributes}
	}

	tests := []struct {
		name    string
		options []tree.AlterTableOption
		want    bool
	}{
		{name: "no options", options: nil, want: false},
		{
			name:    "alter index state",
			options: []tree.AlterTableOption{&tree.AlterOptionAlterIndex{}},
			want:    true,
		},
		{
			name:    "reindex",
			options: []tree.AlterTableOption{&tree.AlterOptionAlterReIndex{}},
			want:    true,
		},
		{
			name: "drop index",
			options: []tree.AlterTableOption{
				&tree.AlterOptionDrop{Typ: tree.AlterTableDropIndex},
			},
			want: true,
		},
		{
			name: "drop key",
			options: []tree.AlterTableOption{
				&tree.AlterOptionDrop{Typ: tree.AlterTableDropKey},
			},
			want: true,
		},
		{
			name: "drop primary key",
			options: []tree.AlterTableOption{
				&tree.AlterOptionDrop{Typ: tree.AlterTableDropPrimaryKey},
			},
			want: true,
		},
		{
			name: "drop indexed column",
			options: []tree.AlterTableOption{
				&tree.AlterOptionDrop{Typ: tree.AlterTableDropColumn},
			},
			want: true,
		},
		{
			name: "drop foreign key metadata",
			options: []tree.AlterTableOption{
				&tree.AlterOptionDrop{Typ: tree.AlterTableDropForeignKey},
			},
			want: false,
		},
		{
			name: "add primary key",
			options: []tree.AlterTableOption{
				&tree.AlterOptionAdd{Def: &tree.PrimaryKeyIndex{}},
			},
			want: true,
		},
		{
			name: "add secondary index",
			options: []tree.AlterTableOption{
				&tree.AlterOptionAdd{Def: &tree.Index{}},
			},
			want: true,
		},
		{
			name: "add unique index",
			options: []tree.AlterTableOption{
				&tree.AlterOptionAdd{Def: &tree.UniqueIndex{}},
			},
			want: true,
		},
		{
			name: "add fulltext index",
			options: []tree.AlterTableOption{
				&tree.AlterOptionAdd{Def: &tree.FullTextIndex{}},
			},
			want: true,
		},
		{
			name: "add plain column",
			options: []tree.AlterTableOption{
				&tree.AlterOptionAdd{Def: indexedColumn()},
			},
			want: false,
		},
		{
			name: "add primary-key column",
			options: []tree.AlterTableOption{
				&tree.AlterOptionAdd{Def: indexedColumn(tree.NewAttributePrimaryKey())},
			},
			want: true,
		},
		{
			name: "add key column",
			options: []tree.AlterTableOption{
				&tree.AlterOptionAdd{Def: indexedColumn(tree.NewAttributeKey())},
			},
			want: true,
		},
		{
			name: "add unique column",
			options: []tree.AlterTableOption{
				&tree.AlterOptionAdd{Def: indexedColumn(tree.NewAttributeUnique())},
			},
			want: true,
		},
		{
			name: "add unique-key column",
			options: []tree.AlterTableOption{
				&tree.AlterOptionAdd{Def: indexedColumn(tree.NewAttributeUniqueKey())},
			},
			want: true,
		},
		{
			name: "legacy add unique column",
			options: []tree.AlterTableOption{
				&tree.AlterAddCol{Column: indexedColumn(tree.NewAttributeUniqueKey())},
			},
			want: true,
		},
		{
			name: "multi-column add contains unique column",
			options: []tree.AlterTableOption{
				&tree.AlterTableAddColumnClause{
					NewColumns: []*tree.ColumnTableDef{
						indexedColumn(),
						indexedColumn(tree.NewAttributeUnique()),
					},
				},
			},
			want: true,
		},
		{
			name: "modify column",
			options: []tree.AlterTableOption{
				&tree.AlterTableModifyColumnClause{},
			},
			want: true,
		},
		{
			name: "change column",
			options: []tree.AlterTableOption{
				&tree.AlterTableChangeColumnClause{},
			},
			want: true,
		},
		{
			name: "rename column",
			options: []tree.AlterTableOption{
				&tree.AlterTableRenameColumnClause{},
			},
			want: true,
		},
		{
			name: "alter column",
			options: []tree.AlterTableOption{
				&tree.AlterTableAlterColumnClause{},
			},
			want: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, hasVersionedIndexMutation(tt.options))
		})
	}
}

// #28917: ALTER ... MODIFY/CHANGE copies rows without re-encoding vectors, so changing a vector
// column's declared dimension would leave a mixed-dimension column. checkChangeTypeCompatible must
// reject a dimension change (same element type, different Width) while leaving same-dimension and
// non-vector width changes alone.
func TestCheckChangeTypeCompatibleVectorDimension(t *testing.T) {
	ctx := context.Background()
	vec := func(id types.T, w int32) *plan.Type { return &plan.Type{Id: int32(id), Width: w} }

	// Every width-bearing vector type is covered, not just VECF32 (#28917 review).
	for _, id := range []types.T{
		types.T_array_float32, types.T_array_float64, types.T_array_bf16,
		types.T_array_float16, types.T_array_int8, types.T_array_uint8,
	} {
		require.Error(t, checkChangeTypeCompatible(ctx, vec(id, 3), vec(id, 4)),
			"growing the dimension of %s must be rejected", id.String())
		require.Error(t, checkChangeTypeCompatible(ctx, vec(id, 4), vec(id, 3)),
			"shrinking the dimension of %s must be rejected", id.String())
		require.NoError(t, checkChangeTypeCompatible(ctx, vec(id, 3), vec(id, 3)),
			"same dimension for %s is allowed (nullability/default change)", id.String())
	}

	// A dimension change across element types is rejected at validation too (not left to the
	// per-row cast to fail mid-copy).
	require.Error(t, checkChangeTypeCompatible(ctx, vec(types.T_array_float32, 3), vec(types.T_array_float64, 4)),
		"vecf32(3)->vecf64(4) (element + dimension change) must be rejected")
	// An element-type change that KEEPS the dimension is allowed: the array cast re-encodes rows.
	require.NoError(t, checkChangeTypeCompatible(ctx, vec(types.T_array_float32, 3), vec(types.T_array_float64, 3)),
		"vecf32(3)->vecf64(3) (element change, same dimension) is allowed")

	require.NoError(t, checkChangeTypeCompatible(ctx, vec(types.T_varchar, 10), vec(types.T_varchar, 20)),
		"a non-vector same-type width change is unaffected")
}

func TestAlterBinaryConversionPreservesDeclaredCapacity(t *testing.T) {
	databaseDefaultsProtocol(t, defines.MORPCVersion129)
	for _, tc := range []struct {
		source string
		target types.T
	}{
		{"char(2)", types.T_binary},
		{"varchar(2)", types.T_varbinary},
		{"text", types.T_blob},
	} {
		t.Run(tc.source, func(t *testing.T) {
			mock := newAutoIncrementAlterOptimizer(t)
			definition, err := buildTestCreateTableStmt(mock, "create table capacity_source(v "+tc.source+")")
			require.NoError(t, err)
			original := mock.ctxt.tables["auto_incr_t"]
			original.Cols[1].Typ = definition.Cols[0].Typ
			original.DefaultCharset = definition.DefaultCharset
			before, err := original.Marshal()
			require.NoError(t, err)
			p := mustBuildAndCopy(t, mock, "ALTER TABLE constraint_test.auto_incr_t CONVERT TO CHARACTER SET binary")
			copy := p.GetDdl().GetAlterTable().CopyTableDef
			require.Equal(t, int32(tc.target), copy.Cols[1].Typ.Id)
			require.Equal(t, original.Cols[1].Typ.Width, copy.Cols[1].Typ.Width)
			require.Zero(t, copy.Cols[1].Typ.CollationVersion)
			require.Equal(t, uint32(types.CharsetBinary), copy.DefaultCharset)
			after, err := original.Marshal()
			require.NoError(t, err)
			require.Equal(t, before, after)
		})
	}
	for _, corrupt := range []func(*TableDef){
		func(td *TableDef) { td.Cols[1].Typ.Charset = 4; td.Cols[1].Typ.CollationVersion = 1 },
		func(td *TableDef) { td.KeyFormat = 1 },
		func(td *TableDef) { td.Cols[1].Typ.Charset = 256 },
	} {
		mock := newAutoIncrementAlterOptimizer(t)
		original := mock.ctxt.tables["auto_incr_t"]
		original.Cols[1].Typ = Type{Id: int32(types.T_varchar), Width: 2}
		corrupt(original)
		before, err := original.Marshal()
		require.NoError(t, err)
		_, err = buildSingleStmt(mock, t, "ALTER TABLE constraint_test.auto_incr_t CONVERT TO CHARACTER SET binary")
		require.Error(t, err)
		after, err := original.Marshal()
		require.NoError(t, err)
		require.Equal(t, before, after, "rejected source metadata must remain unchanged")
	}
}

func TestAlterBinaryConvertAlgorithm(t *testing.T) {
	for _, tc := range []struct {
		sql  string
		want plan.AlterTable_AlgorithmType
	}{
		{"ALTER TABLE t CONVERT TO CHARACTER SET binary", plan.AlterTable_COPY},
		{"ALTER TABLE t DEFAULT CHARACTER SET binary", plan.AlterTable_INPLACE},
		{"ALTER TABLE t CONVERT TO CHARACTER SET utf8mb4", plan.AlterTable_COPY},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			stmt := mustParseStmt(t, context.Background(), tc.sql)
			defer stmt.Free()
			got, err := ResolveAlterTableAlgorithm(context.Background(), stmt.(*tree.AlterTable).Options, &TableDef{})
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestAlterBinaryConversionUsesFinalCombinedSchema(t *testing.T) {
	databaseDefaultsProtocol(t, defines.MORPCVersion129)
	for _, clauses := range []string{
		"ADD COLUMN extra VARCHAR(2) CHARACTER SET utf8mb4, CONVERT TO CHARACTER SET binary",
		"ADD COLUMN (extra VARCHAR(2), extra2 VARCHAR(2)), CONVERT TO CHARACTER SET binary",
		"CONVERT TO CHARACTER SET binary, ADD COLUMN (extra VARCHAR(2), extra2 VARCHAR(2))",
		"CONVERT TO CHARACTER SET binary, ADD COLUMN extra VARCHAR(2) CHARACTER SET utf8mb4",
		"MODIFY COLUMN v VARCHAR(2) CHARACTER SET utf8mb4, CONVERT TO CHARACTER SET binary",
		"CONVERT TO CHARACTER SET binary, MODIFY COLUMN v VARCHAR(2) CHARACTER SET utf8mb4",
		"CHANGE COLUMN v value_col VARCHAR(2) CHARACTER SET utf8mb4, CONVERT TO CHARACTER SET binary",
		"CONVERT TO CHARACTER SET binary, CHANGE COLUMN v value_col VARCHAR(2) CHARACTER SET utf8mb4",
	} {
		t.Run(clauses, func(t *testing.T) {
			mock := newAutoIncrementAlterOptimizer(t)
			old := mock.ctxt.tables["auto_incr_t"]
			old.Cols[1].Typ = Type{Id: int32(types.T_varchar), Width: 2, Charset: uint32(types.CharsetUTF8)}
			before, err := old.Marshal()
			require.NoError(t, err)
			p := mustBuildAndCopy(t, mock, "ALTER TABLE constraint_test.auto_incr_t "+clauses)
			copy := p.GetDdl().GetAlterTable().CopyTableDef
			for _, col := range copy.Cols {
				if col.Name == "v" || col.Name == "extra" || col.Name == "extra2" || col.Name == "value_col" {
					require.Equal(t, int32(types.T_varbinary), col.Typ.Id)
					require.Equal(t, int32(2), col.Typ.Width)
				}
			}
			require.Equal(t, uint32(types.CharsetBinary), copy.DefaultCharset)
			after, err := old.Marshal()
			require.NoError(t, err)
			require.Equal(t, before, after)
		})
	}
}

func TestAlterCopyPartitionKeyValuesUseBoundDottedIdentifier(t *testing.T) {
	source := &TableDef{
		Cols:          []*ColDef{{Name: "a.b"}, {Name: "b"}},
		Name2ColIndex: map[string]int32{"a.b": 0, "b": 1},
		Partition: &plan.Partition{PartitionDefs: []*plan.PartitionDef{{
			Def: &Expr{Expr: &plan.Expr_Col{Col: &plan.ColRef{Name: "records.a.b", ColPos: 0}}},
		}}},
	}
	copied := map[string]selectExpr{
		"a.b": {sexprType: exprColumnName, sexprStr: "a.b"},
		"b":   {sexprType: exprColumnName, sexprStr: "b"},
	}
	require.True(t, alterCopyPartitionKeyValuesUnchanged(source, source, copied))
	copied["a.b"] = selectExpr{sexprType: exprConstValue, sexprStr: "1"}
	require.False(t, alterCopyPartitionKeyValuesUnchanged(source, source, copied))
}

func TestSchemaEvolutionCopyClearsFeature(t *testing.T) {
	table := &plan.TableDef{
		Name: "t1", FeatureFlag: features.SchemaEvolved, Pkey: &plan.PrimaryKeyDef{},
		Cols: []*plan.ColDef{{Name: "flag", OriginName: "flag", Typ: types.T_bool.ToType().PlanType(), Seqnum: 7}},
	}
	copied, err := buildCopyTableDef(t.Context(), table)
	require.NoError(t, err)
	require.False(t, features.IsSchemaEvolved(copied.FeatureFlag))
	require.True(t, features.IsSchemaEvolved(table.FeatureFlag))
}

func TestAstFindDefaultFuncLikeEscape(t *testing.T) {
	stmts, err := mysql.Parse(t.Context(), "SELECT a LIKE 'x%' ESCAPE DEFAULT(e)", 1)
	require.NoError(t, err)
	require.Len(t, stmts, 1)
	sel, ok := stmts[0].(*tree.Select)
	require.True(t, ok)
	sc, ok := sel.Select.(*tree.SelectClause)
	require.True(t, ok)
	require.Len(t, sc.Exprs, 1)

	expr := sc.Exprs[0].Expr
	require.True(t, astFindDefaultFunc(expr, "e"))
	require.True(t, astFindDefaultFunc(expr, "E"))
	require.True(t, astFindDefaultFunc(expr, ""))
	require.False(t, astFindDefaultFunc(expr, "a"))

	defStmts, err := mysql.Parse(t.Context(), "SELECT DEFAULT(a)", 1)
	require.NoError(t, err)
	defA := defStmts[0].(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr
	serialExpr := &tree.SerialExtractExpr{SerialExpr: defA}
	require.True(t, astFindDefaultFunc(serialExpr, "a"))
	require.False(t, astFindDefaultFunc(serialExpr, "b"))
	serialIdxExpr := &tree.SerialExtractExpr{IndexExpr: defA}
	require.True(t, astFindDefaultFunc(serialIdxExpr, "a"))

	intervalExpr := &tree.IntervalExpr{Expr: defA}
	require.True(t, astFindDefaultFunc(intervalExpr, "a"))

	matchExpr := &tree.FullTextMatchExpr{Pattern: defA}
	require.True(t, astFindDefaultFunc(matchExpr, "a"))

	exprList := &tree.ExprList{Exprs: tree.Exprs{defA}}
	require.True(t, astFindDefaultFunc(exprList, "a"))
	require.False(t, astFindDefaultFunc(exprList, "b"))
}

func TestAlterTinyIntDisplayWidthWithForeignKey(t *testing.T) {
	for _, change := range [][2]string{{"tinyint", "tinyint(1)"}, {"tinyint(1)", "tinyint"}} {
		for _, col := range []string{"id", "pid"} {
			mock := newTestOptimizer(t)
			table, err := buildTestCreateTableStmt(mock, "create table tiny_fk(id "+change[0]+" primary key, pid "+change[0]+")")
			require.NoError(t, err)
			table.Cols[0].ColId, table.Cols[1].ColId = 1, 2
			table.Fkeys = []*plan.ForeignKeyDef{{Name: "fk", Cols: []uint64{2}, ForeignCols: []uint64{1}}}
			table.RefChildTbls = []uint64{0}
			mock.ctxt.tables["tiny_fk"] = table
			mock.ctxt.objects["tiny_fk"] = &ObjectRef{SchemaName: "tpch", ObjName: "tiny_fk"}
			sql := "alter table tiny_fk modify " + col + " " + change[1]
			if col == "id" {
				sql += " not null"
			}
			for _, algorithm := range []string{"inplace", "copy"} {
				stmt := sql + ", algorithm=" + algorithm
				p, err := buildSingleStmt(mock, t, stmt)
				require.NoError(t, err, stmt)
				if algorithm == "copy" {
					target := FindColumn(p.GetDdl().GetAlterTable().CopyTableDef.Cols, col)
					require.NotEqual(t, FindColumn(table.Cols, col).Typ.Width, target.Typ.Width, stmt)
				}
			}
			_, err = buildSingleStmt(mock, t, "alter table tiny_fk modify pid tinyint unsigned, algorithm=copy")
			require.ErrorContains(t, err, "foreign key")
		}
	}
}

func TestReindexRequiresStoredAlgorithm(t *testing.T) {
	for _, algo := range []string{"hnsw", "ivfflat", "ivfpq", "cagra", "fulltext2"} {
		t.Run(algo, func(t *testing.T) {
			mock := newTestOptimizer(t)
			mock.ctxt.tables["t1"].Indexes = []*plan.IndexDef{{IndexName: "MixedIdx", IndexAlgo: algo, Parts: []string{"a"}, TableExist: true}}
			const stmt = "ALTER TABLE t1 ALTER REINDEX mixedidx "
			wrong := "ivfflat"
			if algo == wrong {
				wrong = "hnsw"
			}
			_, err := buildSingleStmt(mock, t, stmt+wrong)
			require.ErrorContains(t, err, "REINDEX 'MixedIdx' specifies")
			p := mustBuildAndCopy(t, mock, stmt+algo)
			require.Equal(t, "MixedIdx", p.GetDdl().GetAlterTable().Actions[0].GetAlterReindex().IndexName)
		})
	}
}
