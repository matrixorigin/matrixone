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

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/collation"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

// only use in developing
func TestSingleSQLQuery(t *testing.T) {
	//sql := "update emp set comm = 1200 where deptno = 10"
	//sql := "update dept set dname = 'XXX' where deptno = 10"
	//sql := "update emp set sal = sal + 500, comm = 1200 where deptno = 10"
	//sql := "update emp set empno = empno + 500, ename = 'LINJUNHONG' where deptno = 10"
	//sql := "update emp t1 set t1.sal = t1.sal + 500, t1.comm = 1200 where t1.deptno = 10"
	//sql := "update emp t1 set sal = sal + 500, comm = 1200 where t1.deptno = 10"
	//sql := "update emp t1 set t1.sal = sal + 500, comm = 1200 where deptno = 10"

	//sql := "update employees set ename = 'XXX', sal = sal + 2000 where empno = 7654"
	//sql := "update employees set ename = 'XXX' where empno = 7654"
	//sql := "update employees set ename = 'XXX', sal = sal + 2000 where deptno = 10"

	//sql := "update emp,dept set emp.sal = 4000, dept.loc = 'XXX' where emp.deptno = 20"
	//sql := "update emp t1,dept t2 set t1.sal = 4000, t2.loc = 'XXX' where t1.deptno = 20"
	//sql := "update emp t1,dept t2 set t1.ename = 'MEIXI', t2.loc = 'XXX' where t1.deptno = 20"
	//sql := "update emp t1, dept t2 set t1.ename = 'MEIXI', t1.empno = 1234, t2.loc = 'XXX' where t1.deptno = 20"
	//sql := "update emp,dept set emp.sal = 4000 where emp.deptno = 20"

	//sql := "update emp left join dept on emp.deptno = dept.deptno set emp.sal = 5000, dept.loc = 'YYY'"
	//sql := "update emp left join dept on emp.deptno = dept.deptno set emp.ename = 'MEIXI', dept.loc = 'YYY'"
	//sql := "update emp t1 left join dept t2 on t1.deptno = t2.deptno set t1.ename = 'MEIXI', t2.loc = 'YYY'"
	//sql := "update emp left join dept on emp.deptno = dept.deptno set emp.ename = 'MEIXI', dept.loc = 'YYY' where dept.deptno = 10"

	sql := "update emp, (select deptno from dept) as tx set emp.sal = 3333 where tx.deptno = emp.empno"

	mock := NewMockOptimizer(true, newPlanTestProcess(t))
	logicPlan, err := runOneStmt(mock, t, sql)
	if err != nil {
		t.Fatalf("%+v", err)
	}
	outPutPlan(logicPlan, false, t)
}

func TestRegularIndexDMLRejectsStalePrefixMetadata(t *testing.T) {
	tests := []struct {
		name string
		sql  string
	}{
		{name: "insert", sql: "insert into constraint_test.dept values (1, 'SALES', 'NY')"},
		{name: "update", sql: "update constraint_test.dept set dname = 'SALES' where deptno = 1"},
		{name: "delete", sql: "delete from constraint_test.dept where deptno = 1"},
		{name: "replace", sql: "replace into constraint_test.dept values (1, 'SALES', 'NY')"},
	}

	for _, test := range tests {
		t.Run(test.name+"/valid", func(t *testing.T) {
			_, err := runOneStmt(NewMockOptimizer(true, newPlanTestProcess(t)), t, test.sql)
			require.NoError(t, err)
		})

		t.Run(test.name+"/stale", func(t *testing.T) {
			mock := NewMockOptimizer(true, newPlanTestProcess(t))
			tableDef := mock.ctxt.tables["dept"]
			require.NotNil(t, tableDef)
			require.NotEmpty(t, tableDef.Indexes)
			tableDef.Indexes[0].IndexName = "idx_dname"
			tableDef.Indexes[0].IndexAlgoParams = `{"prefix_lengths":"old_dname:4"}`

			_, err := runOneStmt(mock, t, test.sql)
			require.ErrorContains(t, err, "invalid prefix metadata for index \"idx_dname\"")
		})
	}
}

// Single column unique index
func TestSingleTableDeleteSQL(t *testing.T) {
	mock := NewMockOptimizer(true, newPlanTestProcess(t))

	sqls := []string{
		"DELETE FROM emp where sal > 2000",
		"delete from emp t1 where t1.sal > 2000",
		"delete from emp where empno > 3000",
		"delete from emp where ename = 'SMITH'",
		"delete from dept where deptno = 10",
		"delete from dept where dname = 'RESEARCH'",
		"delete from dept where deptno = 10 order by dname limit 1",
		"delete from emp where deptno = 20 order by sal limit 2",
		"delete from emp where empno > 7800 order by empno limit 2",
	}

	runTestShouldPass(mock, t, sqls, false, false)
}

// Composite unique index
func TestCompositeUniqueIndexTableInsertSQL(t *testing.T) {
	mock := NewMockOptimizer(true, newPlanTestProcess(t))

	sqls := []string{
		"insert into dept values(), (), ()",
		"insert into dept select * from dept where deptno = 10",
		"insert into dept select * from dept where dname = 'RESEARCH'",
		"insert into dept select * from dept where deptno = 10 order by dname limit 1",
		"insert into constraint_test.emp (empno, ename, job) values (1, 'SMITH', 'CLERK')",
		"insert into emp values (1, 'SMITH', 'CLERK', 7788, '2024-01-01', 3000, 0, 10)",
	}

	runTestShouldPass(mock, t, sqls, false, false)
}

func TestAppendDedupAndMultiUpdateNodesForBindInsert_CompositeUniqueLockKeyMaterialized(t *testing.T) {
	mock := NewMockOptimizer(true, newPlanTestProcess(t))
	sql := "insert into constraint_test.emp values (1, 'SMITH', 'CLERK', 7788, '2024-01-01', 3000, 0, 10)"

	stmts, err := mysql.Parse(mock.CurrentContext().GetContext(), sql, 1)
	require.NoError(t, err)
	require.Len(t, stmts, 1)

	stmt, ok := stmts[0].(*tree.Insert)
	require.True(t, ok)

	builder := NewQueryBuilder(planpb.Query_SELECT, mock.CurrentContext(), false, true)
	bindCtx := NewBindContext(builder, nil)

	dmlCtx := NewDMLContext()
	objRef, tableDef, err := builder.compCtx.Resolve("constraint_test", "emp", nil, nil)
	require.NoError(t, err)
	require.NotNil(t, objRef)
	require.NotNil(t, tableDef)
	dmlCtx.objRefs = []*planpb.ObjectRef{objRef}
	dmlCtx.tableDefs = []*planpb.TableDef{tableDef}

	lastNodeID, colName2Idx, skipUniqueIdx, _, err := builder.initInsertReplaceStmt(
		bindCtx, stmt.Rows, stmt.Columns, dmlCtx.objRefs[0], dmlCtx.tableDefs[0], false, false, false,
	)
	require.NoError(t, err)

	// Force dedup path for composite unique index to cover lock-key materialization branch.
	forced := false
	for i, idxDef := range dmlCtx.tableDefs[0].Indexes {
		if idxDef.Unique && len(idxDef.Parts) > 1 {
			skipUniqueIdx[i] = false
			forced = true
		}
	}
	require.True(t, forced)

	_, err = builder.appendDedupAndMultiUpdateNodesForBindInsert(
		bindCtx, dmlCtx, lastNodeID, colName2Idx, skipUniqueIdx, nil, nil, -1, false,
	)
	require.NoError(t, err)
}

func TestAppendDedupAndMultiUpdateNodesForBindInsert_SingleUniqueMissingCol(t *testing.T) {
	mock := NewMockOptimizer(true, newPlanTestProcess(t))
	sql := "insert into constraint_test.dept values (10, 'RESEARCH', 'NEW YORK')"

	stmts, err := mysql.Parse(mock.CurrentContext().GetContext(), sql, 1)
	require.NoError(t, err)
	require.Len(t, stmts, 1)
	stmt, ok := stmts[0].(*tree.Insert)
	require.True(t, ok)

	builder := NewQueryBuilder(planpb.Query_SELECT, mock.CurrentContext(), false, true)
	bindCtx := NewBindContext(builder, nil)

	dmlCtx := NewDMLContext()
	objRef, tableDef, err := builder.compCtx.Resolve("constraint_test", "dept", nil, nil)
	require.NoError(t, err)
	dmlCtx.objRefs = []*planpb.ObjectRef{objRef}
	dmlCtx.tableDefs = []*planpb.TableDef{tableDef}

	lastNodeID, colName2Idx, skipUniqueIdx, _, err := builder.initInsertReplaceStmt(
		bindCtx, stmt.Rows, stmt.Columns, dmlCtx.objRefs[0], dmlCtx.tableDefs[0], false, false, false,
	)
	require.NoError(t, err)

	delete(colName2Idx, tableDef.Name+".dname")

	_, err = builder.appendDedupAndMultiUpdateNodesForBindInsert(
		bindCtx, dmlCtx, lastNodeID, colName2Idx, skipUniqueIdx, nil, nil, -1, false,
	)
	require.Error(t, err)
	require.Contains(t, err.Error(), "can not find colName = dname")
}

func TestAppendDedupAndMultiUpdateNodesForBindInsert_CompositeUniqueMissingPartInProjection(t *testing.T) {
	mock := NewMockOptimizer(true, newPlanTestProcess(t))
	sql := "insert into constraint_test.emp values (1, 'SMITH', 'CLERK', 7788, '2024-01-01', 3000, 0, 10)"

	stmts, err := mysql.Parse(mock.CurrentContext().GetContext(), sql, 1)
	require.NoError(t, err)
	require.Len(t, stmts, 1)
	stmt, ok := stmts[0].(*tree.Insert)
	require.True(t, ok)

	builder := NewQueryBuilder(planpb.Query_SELECT, mock.CurrentContext(), false, true)
	bindCtx := NewBindContext(builder, nil)

	dmlCtx := NewDMLContext()
	objRef, tableDef, err := builder.compCtx.Resolve("constraint_test", "emp", nil, nil)
	require.NoError(t, err)
	dmlCtx.objRefs = []*planpb.ObjectRef{objRef}
	dmlCtx.tableDefs = []*planpb.TableDef{tableDef}

	lastNodeID, colName2Idx, skipUniqueIdx, _, err := builder.initInsertReplaceStmt(
		bindCtx, stmt.Rows, stmt.Columns, dmlCtx.objRefs[0], dmlCtx.tableDefs[0], false, false, false,
	)
	require.NoError(t, err)

	for i, idxDef := range dmlCtx.tableDefs[0].Indexes {
		if idxDef.Unique && len(idxDef.Parts) > 1 {
			skipUniqueIdx[i] = false
			lockColName := idxDef.IndexTableName + "." + catalog.IndexTableIndexColName
			colName2Idx[lockColName] = 0
		}
	}

	delete(colName2Idx, tableDef.Name+".job")

	_, err = builder.appendDedupAndMultiUpdateNodesForBindInsert(
		bindCtx, dmlCtx, lastNodeID, colName2Idx, skipUniqueIdx, nil, nil, -1, false,
	)
	require.Error(t, err)
	require.Contains(t, err.Error(), "can not find colName = job")
}

func TestAppendDedupAndMultiUpdateNodesForBindInsert_CompositeUniqueMissingPartInLockMaterialization(t *testing.T) {
	mock := NewMockOptimizer(true, newPlanTestProcess(t))
	sql := "insert into constraint_test.emp values (1, 'SMITH', 'CLERK', 7788, '2024-01-01', 3000, 0, 10)"

	stmts, err := mysql.Parse(mock.CurrentContext().GetContext(), sql, 1)
	require.NoError(t, err)
	require.Len(t, stmts, 1)
	stmt, ok := stmts[0].(*tree.Insert)
	require.True(t, ok)

	builder := NewQueryBuilder(planpb.Query_SELECT, mock.CurrentContext(), false, true)
	bindCtx := NewBindContext(builder, nil)

	dmlCtx := NewDMLContext()
	objRef, tableDef, err := builder.compCtx.Resolve("constraint_test", "emp", nil, nil)
	require.NoError(t, err)
	dmlCtx.objRefs = []*planpb.ObjectRef{objRef}
	dmlCtx.tableDefs = []*planpb.TableDef{tableDef}

	lastNodeID, colName2Idx, skipUniqueIdx, _, err := builder.initInsertReplaceStmt(
		bindCtx, stmt.Rows, stmt.Columns, dmlCtx.objRefs[0], dmlCtx.tableDefs[0], false, false, false,
	)
	require.NoError(t, err)

	for i, idxDef := range dmlCtx.tableDefs[0].Indexes {
		if idxDef.Unique && len(idxDef.Parts) > 1 {
			skipUniqueIdx[i] = false
		}
	}

	delete(colName2Idx, tableDef.Name+".job")

	_, err = builder.appendDedupAndMultiUpdateNodesForBindInsert(
		bindCtx, dmlCtx, lastNodeID, colName2Idx, skipUniqueIdx, nil, nil, -1, false,
	)
	require.Error(t, err)
	require.Contains(t, err.Error(), "can not find colName = job")
}

func TestAppendDedupAndMultiUpdateNodesForBindInsert_SecondaryIndexMissingPart(t *testing.T) {
	mock := NewMockOptimizer(true, newPlanTestProcess(t))
	sql := "insert into constraint_test.dept values (10, 'RESEARCH', 'NEW YORK')"

	stmts, err := mysql.Parse(mock.CurrentContext().GetContext(), sql, 1)
	require.NoError(t, err)
	require.Len(t, stmts, 1)
	stmt, ok := stmts[0].(*tree.Insert)
	require.True(t, ok)

	builder := NewQueryBuilder(planpb.Query_SELECT, mock.CurrentContext(), false, true)
	bindCtx := NewBindContext(builder, nil)

	dmlCtx := NewDMLContext()
	objRef, tableDef, err := builder.compCtx.Resolve("constraint_test", "dept", nil, nil)
	require.NoError(t, err)
	dmlCtx.objRefs = []*planpb.ObjectRef{objRef}
	dmlCtx.tableDefs = []*planpb.TableDef{tableDef}

	lastNodeID, colName2Idx, skipUniqueIdx, _, err := builder.initInsertReplaceStmt(
		bindCtx, stmt.Rows, stmt.Columns, dmlCtx.objRefs[0], dmlCtx.tableDefs[0], false, false, false,
	)
	require.NoError(t, err)

	delete(colName2Idx, tableDef.Name+".loc")

	_, err = builder.appendDedupAndMultiUpdateNodesForBindInsert(
		bindCtx, dmlCtx, lastNodeID, colName2Idx, skipUniqueIdx, nil, nil, -1, false,
	)
	require.Error(t, err)
	require.Contains(t, err.Error(), "can not find colName = loc")
}

func TestCompositeUniqueIndexTableDeleteSQL(t *testing.T) {
	mock := NewMockOptimizer(true, newPlanTestProcess(t))

	sqls := []string{
		"delete from employees where sal > 2000",
		"delete from employees t1 where t1.sal > 2000",
		"delete from employees where empno > 3000",
		"delete from employees where ename = 'SMITH'",
		"delete from employees where empno = 7698",
		"delete from employees where empno = 7698 and ename = 'BLAKE'",
		"delete from employees where deptno = 20 order by sal limit 2",
		"delete from employees where empno > 7800 order by empno limit 2",
		"delete employees, dept from employees, dept where employees.deptno = dept.deptno and sal > 2000",
		"DELETE FROM employees, dept USING employees INNER JOIN dept WHERE employees.deptno = dept.deptno",
	}

	runTestShouldPass(mock, t, sqls, false, false)
}

// Single column unique index
func TestMultiTableDeleteSQL(t *testing.T) {
	mock := NewMockOptimizer(true, newPlanTestProcess(t))
	sqls := []string{
		"delete emp,dept from emp ,dept where emp.deptno = dept.deptno and emp.deptno = 10",
		"delete emp,dept from emp ,dept where emp.deptno = dept.deptno and sal > 2000",
		"delete t1,t2  from emp as t1,dept as t2 where t1.deptno = t2.deptno and t1.deptno = 10",
		"delete t1,dept from emp as t1,dept where t1.deptno = dept.deptno and t1.deptno = 10",
		"delete emp,dept from emp ,dept where emp.deptno = dept.deptno and empno > 7800",
		"delete emp,dept from emp ,dept where emp.deptno = dept.deptno and empno = 7839",
		"DELETE FROM emp, dept USING emp INNER JOIN dept WHERE emp.deptno = dept.deptno",
		"delete emp,dept from emp,dept where emp.deptno = dept.deptno",
		"delete emp from emp left join dept on emp.deptno = dept.deptno where dept.deptno = 20",
		"delete emp from emp left join dept on emp.deptno = dept.deptno where emp.sal > 2000",
		"delete t1 from emp as t1 left join dept as t2 on t1.deptno = t2.deptno where t1.sal > 2000",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

// Delete without index table
func TestWithoutIndexTableDeleteSQL(t *testing.T) {
	mock := NewMockOptimizer(true, newPlanTestProcess(t))

	sqls := []string{
		"delete from nation",
		"delete nation, nation2 from nation join nation2 on nation.n_name = nation2.n_name",
		"DELETE FROM NATION",
		"DELETE FROM NATION WHERE N_NATIONKEY > 10",
		"DELETE FROM NATION WHERE N_NATIONKEY > 10 ORDER BY N_NAME LIMIT 5",
		"DELETE FROM NATION WHERE N_NATIONKEY > 10 LIMIT 20",
	}

	runTestShouldPass(mock, t, sqls, false, false)
}

func TestSingleTableUpdate(t *testing.T) {
	mock := NewMockOptimizer(true, newPlanTestProcess(t))

	sqls := []string{
		"update dept set dname = 'XXX' where deptno = 10",
		"update dept set deptno = '50' where loc = 'NEW YORK'",
		"update emp set comm = 1200 where deptno = 10",
		"update emp set sal = sal + 500, comm = 1200 where deptno = 10",
		"update emp set empno = empno + 500, ename = 'LINJUNHONG' where deptno = 10",
		"update employees set ename = 'XXX', sal = sal + 2000 where empno = 7654",
		"update employees set ename = 'XXX' where empno = 7654",
		"update employees set ename = 'XXX', sal = sal + 2000 where deptno = 10",
	}

	runTestShouldPass(mock, t, sqls, false, false)
}

func TestSingleTableWithAliasUpdate(t *testing.T) {
	mock := NewMockOptimizer(true, newPlanTestProcess(t))

	sqls := []string{
		"update emp t1 set t1.sal = t1.sal + 500, t1.comm = 1200 where t1.deptno = 10",
		"update emp t1 set sal = sal + 500, comm = 1200 where t1.deptno = 10",
		"update emp t1 set t1.sal = sal + 500, comm = 1200 where t1.deptno = 10",
		"update emp t1 set t1.sal = t1.sal + 500, comm = 1200 where t1.deptno = 10",
		"update emp t1 set t1.sal = sal + 500, comm = 1200 where deptno = 10",

		"update emp t1 set t1.empno = t1.empno + 500, t1.ename = 'LINJUNHONG' where t1.deptno = 10",
		"update emp t1 set empno = empno + 500, ename = 'LINJUNHONG' where t1.deptno = 10",
		"update emp t1 set empno = empno + 500, ename = 'LINJUNHONG' where deptno = 10",
		"update emp t1 set t1.empno = empno + 500, ename = 'LINJUNHONG' where t1.deptno = 10",
		"update emp t1 set t1.empno = t1.empno + 500, ename = 'LINJUNHONG' where t1.deptno = 10",
	}

	runTestShouldPass(mock, t, sqls, false, false)
}

func TestMultiTableUpdate(t *testing.T) {
	mock := NewMockOptimizer(true, newPlanTestProcess(t))

	sqls := []string{
		//1.-----------------
		"update emp,dept set emp.sal = 4000, dept.loc = 'XXX' where emp.deptno = 20",
		"update emp t1,dept t2 set t1.sal = 4000, t2.loc = 'XXX' where t1.deptno = 20",
		"update emp t1,dept t2 set t1.ename = 'MEIXI', t2.loc = 'XXX' where t1.deptno = 20",
		"update emp t1, dept t2 set t1.ename = 'MEIXI', t1.empno = 1234, t2.loc = 'XXX' where t1.deptno = 20",
		"update emp,dept set emp.sal = 4000 where emp.deptno = 20",

		//2.---------------- cross join
		"update emp t1, dept t2 set t1.sal = 5000, t2.loc = 'YYY' where t1.deptno = t2.deptno",
		"update emp t1, dept t2 set t1.empno = 5000, t1.ename = 'CLUO', t2.deptno = 50 where t1.deptno = t2.deptno",
		"update emp t1, dept t2 set empno = 5000, loc = 'YYY' where t1.deptno = t2.deptno",
		"update emp t1, dept t2 set t1.sal = 5000, loc = 'YYY' where t1.deptno = t2.deptno",

		//3.--------------- inner join
		"UPDATE emp t1 inner join dept t2 on t1.deptno = t2.deptno set t1.sal = t1.sal + 500",
		"UPDATE emp t1 inner join dept t2 on t1.deptno = t2.deptno set t1.sal = t1.sal + 500, ename = 'CLUO'",
		"UPDATE emp t1 inner join dept t2 on t1.deptno = t2.deptno set t1.sal = t1.sal + 500 where t2.dname = 'RESEARCH'",
		"UPDATE emp t1 inner join dept t2 on t1.deptno = t2.deptno set t1.empno = t2.deptno + 500 where t2.dname = 'RESEARCH'",

		//4.--------------- left join
		"update emp left join dept on emp.deptno = dept.deptno set emp.sal = 5000, dept.loc = 'YYY'",
		"update emp left join dept on emp.deptno = dept.deptno set emp.ename = 'MEIXI', dept.loc = 'YYY'",
		"update emp t1 left join dept t2 on t1.deptno = t2.deptno set t1.ename = 'MEIXI', t2.loc = 'YYY'",
		"update emp left join dept on emp.deptno = dept.deptno set emp.ename = 'MEIXI', dept.loc = 'YYY' where dept.deptno = 10",

		//5. ----------------sub query
		"update emp, (select deptno from dept) as tx set emp.sal = 3333 where tx.deptno = emp.empno",
	}

	runTestShouldPass(mock, t, sqls, false, false)
}

// TestBindReplaceWithUniqueSecondaryIndex verifies that REPLACE INTO on a table
// with both an AUTO_INCREMENT PK and a unique secondary index uses independent
// equality lookup branches instead of an OR join over the base table.
func TestBindReplaceWithUniqueSecondaryIndex(t *testing.T) {
	mock := NewMockOptimizer(true, newPlanTestProcess(t))
	sql := "replace into constraint_test.dept(dname, loc) values ('SALES', 'CHICAGO')"

	stmts, err := mysql.Parse(mock.CurrentContext().GetContext(), sql, 1)
	require.NoError(t, err)
	require.Len(t, stmts, 1)
	stmt, ok := stmts[0].(*tree.Replace)
	require.True(t, ok)

	builder := NewQueryBuilder(planpb.Query_INSERT, mock.CurrentContext(), false, true)
	bindCtx := NewBindContext(builder, nil)

	dmlCtx := NewDMLContext()
	objRef, tableDef, err := builder.compCtx.Resolve("constraint_test", "dept", nil, nil)
	require.NoError(t, err)
	dmlCtx.objRefs = []*planpb.ObjectRef{objRef}
	dmlCtx.tableDefs = []*planpb.TableDef{tableDef}

	hasUnique := false
	for _, idxDef := range tableDef.Indexes {
		if idxDef.Unique {
			hasUnique = true
			break
		}
	}
	require.True(t, hasUnique, "dept table is expected to have a unique secondary index")

	lastNodeID, colName2Idx, skipUniqueIdx, _, err := builder.initInsertReplaceStmt(
		bindCtx, stmt.Rows, stmt.Columns, dmlCtx.objRefs[0], dmlCtx.tableDefs[0], true, false, false,
	)
	require.NoError(t, err)

	rootID, err := builder.appendDedupAndMultiUpdateNodesForBindReplace(
		bindCtx, dmlCtx, lastNodeID, colName2Idx, skipUniqueIdx, nil, nil,
	)
	require.NoError(t, err)
	require.NotZero(t, rootID)

	requireReplaceConflictLookupPlan(t, builder.qry, true)
}

// TestBindReplaceWithCompositeUniqueIndex verifies that for tables with a
// composite unique secondary index the planner probes the serialized hidden
// index key through the same equality-only conflict lookup path.
func TestBindReplaceWithCompositeUniqueIndex(t *testing.T) {
	mock := NewMockOptimizer(true, newPlanTestProcess(t))
	sql := "replace into constraint_test.dept_composite_uk(dname, loc) values ('SALES', 'CHICAGO')"

	stmts, err := mysql.Parse(mock.CurrentContext().GetContext(), sql, 1)
	require.NoError(t, err)
	require.Len(t, stmts, 1)
	stmt, ok := stmts[0].(*tree.Replace)
	require.True(t, ok)

	builder := NewQueryBuilder(planpb.Query_INSERT, mock.CurrentContext(), false, true)
	bindCtx := NewBindContext(builder, nil)

	dmlCtx := NewDMLContext()
	objRef, tableDef, err := builder.compCtx.Resolve("constraint_test", "dept_composite_uk", nil, nil)
	require.NoError(t, err)
	dmlCtx.objRefs = []*planpb.ObjectRef{objRef}
	dmlCtx.tableDefs = []*planpb.TableDef{tableDef}

	lastNodeID, colName2Idx, skipUniqueIdx, _, err := builder.initInsertReplaceStmt(
		bindCtx, stmt.Rows, stmt.Columns, dmlCtx.objRefs[0], dmlCtx.tableDefs[0], true, false, false,
	)
	require.NoError(t, err)

	rootID, err := builder.appendDedupAndMultiUpdateNodesForBindReplace(
		bindCtx, dmlCtx, lastNodeID, colName2Idx, skipUniqueIdx, nil, nil,
	)
	require.NoError(t, err)
	require.NotZero(t, rootID)

	requireReplaceConflictLookupPlan(t, builder.qry, true)
}

func TestBindReplaceSkipsUniqueIndexForStaticNull(t *testing.T) {
	mock := NewMockOptimizer(true, newPlanTestProcess(t))
	sql := "replace into constraint_test.fake_pk_t(a, b) values (null, 'nullable')"

	stmts, err := mysql.Parse(mock.CurrentContext().GetContext(), sql, 1)
	require.NoError(t, err)
	require.Len(t, stmts, 1)
	stmt, ok := stmts[0].(*tree.Replace)
	require.True(t, ok)

	builder := NewQueryBuilder(planpb.Query_INSERT, mock.CurrentContext(), false, true)
	bindCtx := NewBindContext(builder, nil)

	dmlCtx := NewDMLContext()
	objRef, tableDef, err := builder.compCtx.Resolve("constraint_test", "fake_pk_t", nil, nil)
	require.NoError(t, err)
	dmlCtx.objRefs = []*planpb.ObjectRef{objRef}
	dmlCtx.tableDefs = []*planpb.TableDef{tableDef}
	require.Len(t, tableDef.Indexes, 1)
	require.True(t, tableDef.Indexes[0].Unique)

	lastNodeID, colName2Idx, skipUniqueIdx, _, err := builder.initInsertReplaceStmt(
		bindCtx, stmt.Rows, stmt.Columns, dmlCtx.objRefs[0], dmlCtx.tableDefs[0], true, false, false,
	)
	require.NoError(t, err)
	require.Len(t, skipUniqueIdx, 1)
	require.True(t, skipUniqueIdx[0], "unique index should be skipped when a UK part is static NULL")

	rootID, err := builder.appendDedupAndMultiUpdateNodesForBindReplace(
		bindCtx, dmlCtx, lastNodeID, colName2Idx, skipUniqueIdx, getIrregularIndexes(tableDef), nil,
	)
	require.NoError(t, err)
	require.NotZero(t, rootID)

	for _, n := range builder.qry.Nodes {
		require.False(t,
			n.NodeType == planpb.Node_JOIN && n.JoinType == planpb.Node_LEFT,
			"static-NULL UK should not require old-row LEFT JOIN")
	}
}

func TestBindReplaceSkipsCompositeUniqueIndexForAnyStaticNull(t *testing.T) {
	tests := []struct {
		name         string
		sql          string
		wantSkip     bool
		wantLeftJoin bool
	}{
		{
			name:         "one_part_static_null",
			sql:          "replace into constraint_test.fake_pk_composite_t(a, b, c) values (null, 1, 'nullable')",
			wantSkip:     true,
			wantLeftJoin: false,
		},
		{
			name:         "all_parts_non_null",
			sql:          "replace into constraint_test.fake_pk_composite_t(a, b, c) values (1, 1, 'conflict')",
			wantSkip:     false,
			wantLeftJoin: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mock := NewMockOptimizer(true, newPlanTestProcess(t))

			stmts, err := mysql.Parse(mock.CurrentContext().GetContext(), tt.sql, 1)
			require.NoError(t, err)
			require.Len(t, stmts, 1)
			stmt, ok := stmts[0].(*tree.Replace)
			require.True(t, ok)

			builder := NewQueryBuilder(planpb.Query_INSERT, mock.CurrentContext(), false, true)
			bindCtx := NewBindContext(builder, nil)

			dmlCtx := NewDMLContext()
			objRef, tableDef, err := builder.compCtx.Resolve("constraint_test", "fake_pk_composite_t", nil, nil)
			require.NoError(t, err)
			dmlCtx.objRefs = []*planpb.ObjectRef{objRef}
			dmlCtx.tableDefs = []*planpb.TableDef{tableDef}
			require.Len(t, tableDef.Indexes, 1)
			require.True(t, tableDef.Indexes[0].Unique)

			lastNodeID, colName2Idx, skipUniqueIdx, _, err := builder.initInsertReplaceStmt(
				bindCtx, stmt.Rows, stmt.Columns, dmlCtx.objRefs[0], dmlCtx.tableDefs[0], true, false, false,
			)
			require.NoError(t, err)
			require.Len(t, skipUniqueIdx, 1)
			require.Equal(t, tt.wantSkip, skipUniqueIdx[0])

			rootID, err := builder.appendDedupAndMultiUpdateNodesForBindReplace(
				bindCtx, dmlCtx, lastNodeID, colName2Idx, skipUniqueIdx, getIrregularIndexes(tableDef), nil,
			)
			require.NoError(t, err)
			require.NotZero(t, rootID)

			leftJoinFound := false
			for _, n := range builder.qry.Nodes {
				if n.NodeType == planpb.Node_JOIN && n.JoinType == planpb.Node_LEFT {
					leftJoinFound = true
					break
				}
			}
			require.Equal(t, tt.wantLeftJoin, leftJoinFound)
		})
	}
}

func TestUnicodeIndexDiagnosticExpressions(t *testing.T) {
	mock := NewMockOptimizer(true, newPlanTestProcess(t))
	builder := NewQueryBuilder(planpb.Query_SELECT, mock.CurrentContext(), false, true)
	typ := types.T_varchar.ToType().PlanType()
	typ.Charset = uint32(collation.UTF8MB4UnicodeCIIdentity)
	typ.CollationVersion = uint32(collation.RevisionV1)
	table := &planpb.TableDef{Cols: []*planpb.ColDef{{Name: "s", Typ: typ}}, Name2ColIndex: map[string]int32{"s": 0}}
	index := &planpb.IndexDef{IndexName: "uk_named", Parts: []string{"s"}, KeyFormat: collation.KeyFormatV1, IndexAlgoParams: `{"prefix_lengths":"s:3"}`}
	parts, err := builder.makeIndexDedupKeyExprs(table, index, 7, func(name string) (int32, bool) { return 4, name == "s" })
	require.NoError(t, err)
	require.Len(t, parts, 1)
	// Prefix diagnostics use the logical substring expression; applying the
	// opaque physical encoding remains an independent planner operation.
	physical, err := bindIndexKeyExpr(builder.GetContext(), index, DeepCopyExprList(parts))
	require.NoError(t, err)
	require.Equal(t, "physical_collation_key", physical.GetF().Func.ObjName)
	require.NotEqual(t, "physical_collation_key", parts[0].GetF().Func.ObjName)
	copied := DeepCopyNode(&planpb.Node{DedupKeyExprs: parts, PreInsertUkCtx: &planpb.PreInsertUkCtx{KeyDiagnosticExprs: []*planpb.ExprList{{List: parts}}}})
	require.Equal(t, parts, copied.DedupKeyExprs)
	require.NotSame(t, parts[0], copied.DedupKeyExprs[0])
	require.NotSame(t, parts[0], copied.PreInsertUkCtx.KeyDiagnosticExprs[0].List[0])
	index.KeyFormat = 0
	legacy, err := builder.makeIndexDedupKeyExprs(table, index, 7, func(string) (int32, bool) {
		t.Fatal("legacy index must not retain diagnostic expressions")
		return 0, false
	})
	require.NoError(t, err)
	require.Empty(t, legacy)
}
