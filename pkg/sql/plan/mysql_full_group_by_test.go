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
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	pbplan "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func newOnlyFullGroupByTestOptimizer(t *testing.T, sqlMode string) *MockOptimizer {
	t.Helper()
	optimizer := NewMockOptimizer(false)
	optimizer.ctxt.SetSqlModeOverride(sqlMode)
	// Mock constraint_test tables leave Nullable=true on PK columns despite
	// declaring PRIMARY KEY; normalize to real DDL non-nullability.
	for _, tblName := range []string{"emp", "dept"} {
		tbl := optimizer.ctxt.tables[tblName]
		if tbl == nil || tbl.Pkey == nil {
			continue
		}
		for _, pkCol := range tbl.Pkey.Names {
			pos := fullGroupByTestColPos(t, tbl, pkCol)
			tbl.Cols[pos].Default = &pbplan.Default{NullAbility: false}
			tbl.Cols[pos].NotNull = true
			tbl.Cols[pos].Typ.NotNullable = true
		}
	}
	return optimizer
}

func fullGroupByTestColPos(t *testing.T, table *pbplan.TableDef, name string) int32 {
	t.Helper()
	for i, col := range table.Cols {
		if col != nil && strings.EqualFold(col.Name, name) {
			return int32(i)
		}
	}
	t.Fatalf("column %q not found in table %q", name, table.Name)
	return -1
}

func fullGroupByReachableNodeType(qry *pbplan.Query, target pbplan.Node_NodeType) bool {
	if qry == nil {
		return false
	}
	visited := make(map[int32]bool)
	var walk func(int32) bool
	walk = func(id int32) bool {
		if id < 0 || int(id) >= len(qry.Nodes) || visited[id] {
			return false
		}
		visited[id] = true
		n := qry.Nodes[id]
		if n == nil {
			return false
		}
		if n.NodeType == target {
			return true
		}
		for _, child := range n.Children {
			if walk(child) {
				return true
			}
		}
		return false
	}
	for _, step := range qry.Steps {
		if walk(step) {
			return true
		}
	}
	return false
}

func TestOnlyFullGroupByMySQLAndMatrixOneNativeModes(t *testing.T) {
	const p11WhereSingleValue = "select deptno, sum(sal) from constraint_test.emp where deptno = 7"
	const p11UnfilteredImplicitAgg = "select deptno, sum(sal) from constraint_test.emp"
	const p11ExplicitUngrouped = "select deptno, job, sum(sal) from constraint_test.emp group by deptno"
	const whereConstrained = "select deptno, job, sum(sal) from constraint_test.emp where job = 'clerk' group by deptno"
	const whereConstrainedReversed = "select deptno, job, sum(sal) from constraint_test.emp where 'clerk' = job group by deptno"
	const whereConstrainedPKImplicit = "select ename, sum(sal) from constraint_test.emp where empno = 7"
	const primaryKeyDependent = "select empno, ename, sum(sal) from constraint_test.emp group by empno"
	const primaryKeyDependentForUpdate = "select empno, ename, sum(sal) from constraint_test.emp group by empno for update"
	const volatileWhereValue = "select deptno, empno, sum(sal) from constraint_test.emp where empno = floor(rand() * 100) group by deptno"
	const statementStableWhereValue = "select deptno, hiredate, sum(sal) from constraint_test.emp where hiredate = current_date() group by deptno"
	const whereConstrainedOrderBy = "select deptno, sum(sal) from constraint_test.emp where job = 'clerk' group by deptno order by job"
	const whereConstrainedHaving = "select deptno, sum(sal) from constraint_test.emp where job = 'clerk' group by deptno having job = 'clerk'"
	const whereConstrainedHavingImplicit = "select deptno, sum(sal) from constraint_test.emp where deptno = 7 having deptno = 7"
	const primaryKeyDependentHaving = "select empno, sum(sal) from constraint_test.emp group by empno having ename <> ''"
	const primaryKeyDependentOrderBy = "select empno, sum(sal) from constraint_test.emp group by empno order by ename"
	const primaryKeyDependentRollup = "select empno, ename, sum(sal) from constraint_test.emp group by empno with rollup"
	const primaryKeyDependentCube = "select empno, ename, sum(sal) from constraint_test.emp group by cube(empno)"
	const primaryKeyDependentRollupHaving = "select empno, sum(sal) from constraint_test.emp group by empno with rollup having ename <> ''"
	const primaryKeyDependentRollupOrderBy = "select empno, sum(sal) from constraint_test.emp group by empno with rollup order by ename"
	const whereConstrainedRollup = "select deptno, job, sum(sal) from constraint_test.emp where job = 'clerk' group by deptno with rollup"
	const whereConstrainedWindow = "select deptno, first_value(job) over (partition by job order by job), sum(sal) from constraint_test.emp where job = 'clerk' group by deptno"
	const whereConstrainedWindowNoSpec = "select deptno, first_value(job) over (), sum(sal) from constraint_test.emp where job = 'clerk' group by deptno"
	const primaryKeyDependentWindow = "select empno, first_value(ename) over (partition by ename order by ename), sum(sal) from constraint_test.emp group by empno"
	const ungroupedHavingExplicit = "select deptno, sum(sal) from constraint_test.emp group by deptno having job = 'clerk'"
	const ungroupedHavingImplicit = "select sum(sal) from constraint_test.emp having job = 'clerk'"

	tests := []struct {
		name     string
		mode     string
		sql      string
		wantCode uint16
	}{
		{
			name: "p11 where single value without group by succeeds",
			mode: "ONLY_FULL_GROUP_BY",
			sql:  p11WhereSingleValue,
		},
		{
			name:     "p11 unfiltered implicit agg returns 1140",
			mode:     "ONLY_FULL_GROUP_BY",
			sql:      p11UnfilteredImplicitAgg,
			wantCode: moerr.ErrAggregateWithoutGroup,
		},
		{
			name:     "p11 explicit ungrouped returns 1055",
			mode:     "ONLY_FULL_GROUP_BY",
			sql:      p11ExplicitUngrouped,
			wantCode: moerr.ErrUngroupedColumn,
		},
		{
			name: "mysql mode without only full group by stays permissive",
			mode: "STRICT_TRANS_TABLES",
			sql:  p11ExplicitUngrouped,
		},
		{
			name: "mysql only full group by allows where constrained column",
			mode: "ONLY_FULL_GROUP_BY",
			sql:  whereConstrained,
		},
		{
			name: "mysql only full group by allows reversed const equality",
			mode: "ONLY_FULL_GROUP_BY",
			sql:  whereConstrainedReversed,
		},
		{
			name: "mysql only full group by propagates where single value through pk",
			mode: "ONLY_FULL_GROUP_BY",
			sql:  whereConstrainedPKImplicit,
		},
		{
			name: "mysql only full group by allows primary key dependency",
			mode: "ONLY_FULL_GROUP_BY",
			sql:  primaryKeyDependent,
		},
		{
			name: "mysql only full group by allows primary key dependency with for update",
			mode: "ONLY_FULL_GROUP_BY",
			sql:  primaryKeyDependentForUpdate,
		},
		{
			name: "mysql only full group by keeps where constrained window inputs below window stage",
			mode: "ONLY_FULL_GROUP_BY",
			sql:  whereConstrainedWindow,
		},
		{
			name: "mysql only full group by keeps where constrained window argument below window stage",
			mode: "ONLY_FULL_GROUP_BY",
			sql:  whereConstrainedWindowNoSpec,
		},
		{
			name: "mysql only full group by keeps primary key dependent window inputs below window stage",
			mode: "ONLY_FULL_GROUP_BY",
			sql:  primaryKeyDependentWindow,
		},
		{
			name: "mysql only full group by recognizes mode token case and spacing",
			mode: " strict_trans_tables, only_full_group_by ",
			sql:  primaryKeyDependent,
		},
		{
			name:     "mysql only full group by rejects volatile where value",
			mode:     "ONLY_FULL_GROUP_BY",
			sql:      volatileWhereValue,
			wantCode: moerr.ErrUngroupedColumn,
		},
		{
			name: "mysql only full group by allows statement stable where value",
			mode: "ONLY_FULL_GROUP_BY",
			sql:  statementStableWhereValue,
		},
		{
			name: "mysql only full group by allows where constrained order by",
			mode: "ONLY_FULL_GROUP_BY",
			sql:  whereConstrainedOrderBy,
		},
		{
			name: "mysql only full group by allows where constrained having",
			mode: "ONLY_FULL_GROUP_BY",
			sql:  whereConstrainedHaving,
		},
		{
			name: "mysql only full group by allows where constrained having without group by",
			mode: "ONLY_FULL_GROUP_BY",
			sql:  whereConstrainedHavingImplicit,
		},
		{
			name: "mysql only full group by allows primary key dependent having",
			mode: "ONLY_FULL_GROUP_BY",
			sql:  primaryKeyDependentHaving,
		},
		{
			name: "mysql only full group by allows primary key dependent order by",
			mode: "ONLY_FULL_GROUP_BY",
			sql:  primaryKeyDependentOrderBy,
		},
		{
			name:     "mysql only full group by rejects ungrouped having with group by as 1055",
			mode:     "ONLY_FULL_GROUP_BY",
			sql:      ungroupedHavingExplicit,
			wantCode: moerr.ErrUngroupedColumn,
		},
		{
			name:     "mysql only full group by rejects ungrouped having without group by as 1140",
			mode:     "ONLY_FULL_GROUP_BY",
			sql:      ungroupedHavingImplicit,
			wantCode: moerr.ErrAggregateWithoutGroup,
		},
		{
			name:     "mysql only full group by rejects primary key dependent rollup",
			mode:     "ONLY_FULL_GROUP_BY",
			sql:      primaryKeyDependentRollup,
			wantCode: moerr.ErrUngroupedColumn,
		},
		{
			name:     "mysql only full group by rejects primary key dependent cube",
			mode:     "ONLY_FULL_GROUP_BY",
			sql:      primaryKeyDependentCube,
			wantCode: moerr.ErrUngroupedColumn,
		},
		{
			name:     "mysql only full group by rejects primary key dependent rollup having",
			mode:     "ONLY_FULL_GROUP_BY",
			sql:      primaryKeyDependentRollupHaving,
			wantCode: moerr.ErrUngroupedColumn,
		},
		{
			name:     "mysql only full group by rejects primary key dependent rollup order by",
			mode:     "ONLY_FULL_GROUP_BY",
			sql:      primaryKeyDependentRollupOrderBy,
			wantCode: moerr.ErrUngroupedColumn,
		},
		{
			name: "mysql only full group by allows where constrained column across rollup",
			mode: "ONLY_FULL_GROUP_BY",
			sql:  whereConstrainedRollup,
		},
		{
			name:     "matrixone native rejects where single value without group by as 1140",
			mode:     "ONLY_FULL_GROUP_BY,MATRIXONE_NATIVE",
			sql:      p11WhereSingleValue,
			wantCode: moerr.ErrAggregateWithoutGroup,
		},
		{
			name:     "matrixone native rejects where constrained column as 1055",
			mode:     "ONLY_FULL_GROUP_BY,MATRIXONE_NATIVE",
			sql:      whereConstrained,
			wantCode: moerr.ErrUngroupedColumn,
		},
		{
			name:     "matrixone native rejects primary key dependency as 1055",
			mode:     "ONLY_FULL_GROUP_BY,MATRIXONE_NATIVE",
			sql:      primaryKeyDependent,
			wantCode: moerr.ErrUngroupedColumn,
		},
		{
			name:     "matrixone native rejects primary key dependent having as 1055",
			mode:     "ONLY_FULL_GROUP_BY,MATRIXONE_NATIVE",
			sql:      primaryKeyDependentHaving,
			wantCode: moerr.ErrUngroupedColumn,
		},
		{
			name: "matrixone native without only full group by stays permissive",
			mode: "MATRIXONE_NATIVE",
			sql:  p11ExplicitUngrouped,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			mock := newOnlyFullGroupByTestOptimizer(t, test.mode)
			stmts, err := mysql.Parse(mock.CurrentContext().GetContext(), test.sql, 1)
			require.NoError(t, err)

			_, err = BuildPlan(mock.CurrentContext(), stmts[0], false)
			if test.wantCode != 0 {
				require.Error(t, err)
				require.True(t, moerr.IsMoErrCode(err, test.wantCode), "got error %v, want code %d", err, test.wantCode)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestOnlyFullGroupByEnumAndSetColumnValidation(t *testing.T) {
	for _, spec := range []struct {
		typeName   string
		typeID     types.T
		enumValues string
	}{
		{"enum", types.T_enum, "clerk,manager"},
		{"set", types.T_uint64, "clerk,manager"},
	} {
		t.Run(spec.typeName, func(t *testing.T) {
			tests := []struct {
				name    string
				sql     string
				wantErr bool
			}{
				{
					name:    "rejects unconstrained projection",
					sql:     "select deptno, job, sum(sal) from constraint_test.emp group by deptno",
					wantErr: true,
				},
				{
					name: "allows where constrained projection",
					sql:  "select deptno, job, sum(sal) from constraint_test.emp where job = 'clerk' group by deptno",
				},
				{
					name: "allows where constrained having",
					sql:  "select deptno, sum(sal) from constraint_test.emp where job = 'clerk' group by deptno having job = 'clerk'",
				},
				{
					name: "allows primary key dependent projection",
					sql:  "select empno, job, sum(sal) from constraint_test.emp group by empno",
				},
			}

			for _, test := range tests {
				t.Run(test.name, func(t *testing.T) {
					mock := newOnlyFullGroupByTestOptimizer(t, "ONLY_FULL_GROUP_BY")
					tableDef := mock.ctxt.tables["emp"]
					require.NotNil(t, tableDef)
					jobPos := fullGroupByTestColPos(t, tableDef, "job")
					tableDef.Cols[jobPos].Typ.Id = int32(spec.typeID)
					tableDef.Cols[jobPos].Typ.Enumvalues = spec.enumValues

					stmts, err := mysql.Parse(mock.CurrentContext().GetContext(), test.sql, 1)
					require.NoError(t, err)
					_, err = BuildPlan(mock.CurrentContext(), stmts[0], false)
					if test.wantErr {
						require.Error(t, err)
						require.True(t, moerr.IsMoErrCode(err, moerr.ErrUngroupedColumn), "got %v", err)
					} else {
						require.NoError(t, err)
					}
				})
			}
		})
	}
}

func TestOnlyFullGroupByNotNullUniqueKey(t *testing.T) {
	const basic = "select deptno, ename, sum(sal) from constraint_test.emp group by deptno"
	for _, tc := range []struct {
		name    string
		sql     string
		parts   []string
		change  func(*pbplan.TableDef, *pbplan.ColDef, *pbplan.IndexDef)
		wantErr bool
	}{
		{name: "single key"},
		{name: "composite key", parts: []string{"deptno", "mgr"}, sql: "select ename, sum(sal) from constraint_test.emp group by mgr, deptno"},
		{name: "extra group", sql: "select ename, sum(sal) from constraint_test.emp group by deptno, job"},
		{name: "expression having order", sql: "select concat(ename,'!'), sum(sal) from constraint_test.emp group by deptno having ename <> '' order by ename"},
		{name: "alias and duplicate join rows", sql: "select e.deptno, e.ename, count(*) from constraint_test.emp e join constraint_test.emp x on e.mgr=x.mgr group by e.deptno"},
		{name: "other join binding via unique key equality", sql: "select e.deptno, x.ename, count(*) from constraint_test.emp e join constraint_test.emp x on e.deptno=x.deptno group by e.deptno"},
		{name: "derived relation carries unique key", sql: "select deptno, ename, sum(sal) from (select deptno,ename,sal from constraint_test.emp) d group by deptno"},
		{name: "partial composite", parts: []string{"deptno", "mgr"}, wantErr: true},
		{name: "transformed key", sql: "select ename, sum(sal) from constraint_test.emp group by deptno+1", wantErr: true},
		{name: "inactive rollup key", sql: "select deptno, ename, sum(sal) from constraint_test.emp group by deptno with rollup", wantErr: true},
		{name: "nonunique", change: func(_ *pbplan.TableDef, _ *pbplan.ColDef, idx *pbplan.IndexDef) { idx.Unique = false }, wantErr: true},
		{name: "missing index table", change: func(_ *pbplan.TableDef, _ *pbplan.ColDef, idx *pbplan.IndexDef) { idx.TableExist = false }, wantErr: true},
		{name: "invisible constraint", change: func(_ *pbplan.TableDef, _ *pbplan.ColDef, idx *pbplan.IndexDef) { idx.Visible = false }},
		{name: "missing parts", parts: []string{}, wantErr: true},
		{name: "unknown part", parts: []string{"missing_column"}, wantErr: true},
		{name: "duplicate part", parts: []string{"deptno", "DEPTNO"}, wantErr: true},
		{name: "nullable", change: func(_ *pbplan.TableDef, col *pbplan.ColDef, _ *pbplan.IndexDef) { col.Default.NullAbility = true }, wantErr: true},
		{name: "nullable filtered", sql: "select deptno, ename, sum(sal) from constraint_test.emp where deptno is not null group by deptno", change: func(_ *pbplan.TableDef, col *pbplan.ColDef, _ *pbplan.IndexDef) { col.Default.NullAbility = true }},
		{name: "missing storage identity", change: func(_ *pbplan.TableDef, _ *pbplan.ColDef, idx *pbplan.IndexDef) { idx.IndexTableName = "" }, wantErr: true},
		{name: "missing nullability", change: func(_ *pbplan.TableDef, col *pbplan.ColDef, _ *pbplan.IndexDef) { col.Default = nil }, wantErr: true},
		{name: "generated component", change: func(_ *pbplan.TableDef, col *pbplan.ColDef, _ *pbplan.IndexDef) {
			col.GeneratedCol = &pbplan.GeneratedCol{}
		}, wantErr: true},
		{name: "hidden component", change: func(_ *pbplan.TableDef, col *pbplan.ColDef, _ *pbplan.IndexDef) { col.Hidden = true }, wantErr: true},
		{name: "prefix key", change: func(_ *pbplan.TableDef, _ *pbplan.ColDef, idx *pbplan.IndexDef) {
			idx.IndexAlgoParams = `{"prefix_lengths":"deptno:2"}`
		}, wantErr: true},
		{name: "malformed params", change: func(_ *pbplan.TableDef, _ *pbplan.ColDef, idx *pbplan.IndexDef) { idx.IndexAlgoParams = "{" }, wantErr: true},
		{name: "nonordinary index", change: func(_ *pbplan.TableDef, _ *pbplan.ColDef, idx *pbplan.IndexDef) { idx.IndexAlgo = "hnsw" }, wantErr: true},
		{name: "float equality", change: func(_ *pbplan.TableDef, col *pbplan.ColDef, _ *pbplan.IndexDef) {
			col.Typ = pbplan.Type{Id: int32(types.T_float64)}
		}, wantErr: true},
		{name: "char equality", change: func(_ *pbplan.TableDef, col *pbplan.ColDef, _ *pbplan.IndexDef) {
			col.Typ = pbplan.Type{Id: int32(types.T_char), Width: 8}
		}, wantErr: true},
		{name: "collated varchar unicode_ci", change: func(_ *pbplan.TableDef, col *pbplan.ColDef, idx *pbplan.IndexDef) {
			col.Typ = pbplan.Type{Id: int32(types.T_varchar), Width: 8, EnumEncoding: uint32(types.CharsetUTF8)}
			idx.IndexAlgoParams = `{"key_encoding":"utf8mb4_unicode_ci_v1"}`
		}, wantErr: true},
		{name: "collated varchar utf8mb4_bin", change: func(_ *pbplan.TableDef, col *pbplan.ColDef, _ *pbplan.IndexDef) {
			col.Typ = pbplan.Type{Id: int32(types.T_varchar), Width: 8, EnumEncoding: uint32(types.CharsetUTF8MB4Bin)}
		}, wantErr: true},
		{name: "binary varchar", change: func(_ *pbplan.TableDef, col *pbplan.ColDef, _ *pbplan.IndexDef) {
			col.Typ = pbplan.Type{Id: int32(types.T_varchar), Width: 8, EnumEncoding: uint32(types.CharsetBinary)}
		}},
		{name: "binary string", change: func(_ *pbplan.TableDef, col *pbplan.ColDef, _ *pbplan.IndexDef) {
			col.Typ = pbplan.Type{Id: int32(types.T_varbinary), Width: 8}
		}},
		{name: "set column rejected", change: func(_ *pbplan.TableDef, col *pbplan.ColDef, _ *pbplan.IndexDef) {
			col.Typ = pbplan.Type{Id: int32(types.T_uint64), Enumvalues: "a,b"}
		}, wantErr: true},
		{name: "column flag is not a key", change: func(tbl *pbplan.TableDef, col *pbplan.ColDef, _ *pbplan.IndexDef) {
			tbl.Indexes = nil
			col.Unique = true
		}, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			optimizer := newOnlyFullGroupByTestOptimizer(t, "ONLY_FULL_GROUP_BY")
			table := optimizer.ctxt.tables["emp"]
			require.NotNil(t, table)
			for _, name := range []string{"deptno", "mgr"} {
				pos := fullGroupByTestColPos(t, table, name)
				table.Cols[pos].Default = &pbplan.Default{NullAbility: false}
			}
			parts := tc.parts
			if parts == nil {
				parts = []string{"deptno"}
			}
			idx := &pbplan.IndexDef{Unique: true, TableExist: true, IndexTableName: "unique_dept", Visible: true, Parts: parts}
			table.Indexes = []*pbplan.IndexDef{idx}
			pos := fullGroupByTestColPos(t, table, "deptno")
			if tc.change != nil {
				tc.change(table, table.Cols[pos], idx)
			}
			query := tc.sql
			if query == "" {
				query = basic
			}
			logical, err := runOneStmt(optimizer, t, query)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.True(t, fullGroupByReachableNodeType(logical.GetQuery(), pbplan.Node_AGG), "unique-key validation must not eliminate aggregation")
		})
	}
}

func TestGroupByProjectionPreservesCollatedPayload(t *testing.T) {
	optimizer := newOnlyFullGroupByTestOptimizer(t, "ONLY_FULL_GROUP_BY")
	table := optimizer.ctxt.tables["emp"]
	require.NotNil(t, table)
	pos := fullGroupByTestColPos(t, table, "ename")
	table.Cols[pos].Typ.EnumEncoding = uint32(types.CharsetUTF8)
	_, err := runOneStmt(optimizer, t, "select empno,ename,sum(sal) from (select empno,ename,sal from constraint_test.emp) d group by empno")
	require.NoError(t, err, "projection copies the payload; its collation must not be treated as a storage-key proof")
}

func TestOnlyFullGroupByDependencyClosure(t *testing.T) {
	for _, tc := range []struct {
		name    string
		sql     string
		unique  []string
		wantErr bool
	}{
		{"nullable filtered", "select deptno,ename,sum(sal) from constraint_test.emp where deptno is not null group by deptno", []string{"deptno"}, false},
		{"nullable filtered not isnull", "select deptno,ename,sum(sal) from constraint_test.emp where not (deptno is null) group by deptno", []string{"deptno"}, false},
		{"nullable unfiltered", "select deptno,ename,sum(sal) from constraint_test.emp group by deptno", []string{"deptno"}, true},
		{"nullable OR", "select deptno,ename,sum(sal) from constraint_test.emp where deptno is not null or mgr=1 group by deptno", []string{"deptno"}, true},
		{"nullable HAVING", "select deptno,ename,sum(sal) from constraint_test.emp group by deptno having deptno is not null", []string{"deptno"}, true},
		{"nullable outer ON", "select e.deptno,e.ename,count(*) from constraint_test.emp e left join constraint_test.dept d on e.deptno=d.deptno and e.deptno is not null group by e.deptno", []string{"deptno"}, true},
		{"composite filtered", "select ename,sum(sal) from constraint_test.emp where deptno is not null and mgr is not null group by deptno,mgr", []string{"deptno", "mgr"}, false},
		{"composite partly filtered", "select ename,sum(sal) from constraint_test.emp where deptno is not null group by deptno,mgr", []string{"deptno", "mgr"}, true},
		{"derived primary key", "select empno,ename,sum(sal) from (select empno,ename,sal from constraint_test.emp) d group by empno", nil, false},
		{"derived duplicate projection", "select k1,k2,ename,sum(sal) from (select empno k1,empno k2,ename,sal from constraint_test.emp) d group by k2", nil, false},
		{"nested projection aliases", "select id,label,sum(amount) from (select empno id,ename label,sal amount from (select empno,ename,sal from constraint_test.emp) e) d group by id", nil, false},
		{"cte key", "with d as (select empno,ename,sal from constraint_test.emp) select empno,ename,sum(sal) from d group by empno", nil, false},
		{"derived nullable filter", "select k,ename,sum(sal) from (select deptno k,ename,sal from constraint_test.emp) d where k is not null group by k", []string{"deptno"}, false},
		{"projection loses key", "select ename,sum(sal) from (select ename,sal from constraint_test.emp) d group by sal", nil, true},
		{"projection transforms key", "select ename,sum(sal) from (select empno+1 k,ename,sal from constraint_test.emp) d group by k", nil, true},
		{"limit boundary", "select empno,ename,sum(sal) from (select empno,ename,sal from constraint_test.emp limit 2) d group by empno", nil, true},
		{"union boundary", "select empno,ename,sum(sal) from (select empno,ename,sal from constraint_test.emp union all select empno,ename,sal from constraint_test.emp) d group by empno", nil, true},
		{"distinct boundary", "select empno,ename,sum(sal) from (select distinct empno,ename,sal from constraint_test.emp) d group by empno", nil, true},
		{"inner ON", "select e.deptno,d.dname,sum(e.sal) from constraint_test.emp e join constraint_test.dept d on e.deptno=d.deptno group by e.deptno", nil, false},
		{"nullsafe equality", "select e.deptno,d.dname,sum(e.sal) from constraint_test.emp e join constraint_test.dept d on e.deptno<=>d.deptno group by e.deptno", nil, true},
		{"cast equality", "select e.deptno,d.dname,sum(e.sal) from constraint_test.emp e join constraint_test.dept d on cast(e.deptno as char)=d.deptno group by e.deptno", nil, true},
		{"comma WHERE", "select e.deptno,d.dname,sum(e.sal) from constraint_test.emp e,constraint_test.dept d where e.deptno=d.deptno group by e.deptno", nil, false},
		{"USING", "select deptno,d.dname,sum(e.sal) from constraint_test.emp e join constraint_test.dept d using(deptno) group by deptno", nil, false},
		{"left child key", "select e.empno,d.dname,sum(e.sal) from constraint_test.emp e left join constraint_test.dept d on e.deptno=d.deptno group by e.empno", nil, false},
		{"right child key", "select e.empno,d.dname,sum(e.sal) from constraint_test.dept d right join constraint_test.emp e on e.deptno=d.deptno group by e.empno", nil, false},
		{"left foreign key", "select e.deptno,d.dname,sum(e.sal) from constraint_test.emp e left join constraint_test.dept d on e.deptno=d.deptno group by e.deptno", nil, false},
		{"left varying residual", "select e.deptno,d.dname,sum(e.sal) from constraint_test.emp e left join constraint_test.dept d on e.deptno=d.deptno and e.mgr>0 group by e.deptno", nil, true},
		{"left determined residual", "select e.empno,d.dname,sum(e.sal) from constraint_test.emp e left join constraint_test.dept d on e.deptno=d.deptno and e.mgr>0 group by e.empno", nil, false},
		{"left volatile residual", "select e.empno,d.dname,sum(e.sal) from constraint_test.emp e left join constraint_test.dept d on e.deptno=d.deptno and rand()>0 group by e.empno", nil, true},
		{"weak constants stay scoped", "select d.deptno,e.ename,count(*) from constraint_test.emp e left join (select deptno,dname from constraint_test.dept where deptno=1) d on e.deptno=d.deptno group by d.deptno", nil, true},
		{"left reverse direction", "select d.deptno,e.ename,sum(e.sal) from constraint_test.emp e left join constraint_test.dept d on e.deptno=d.deptno group by d.deptno", nil, true},
		{"full outer boundary", "select e.empno,d.dname,count(*) from constraint_test.emp e full outer join constraint_test.dept d on e.deptno=d.deptno group by e.empno", nil, true},
		{"repeated CTE identity", "with d as (select empno,ename from constraint_test.emp) select a.empno,b.ename,count(*) from d a cross join d b group by a.empno", nil, true},
		{"repeated CTE equality", "with d as (select empno,ename from constraint_test.emp) select a.empno,b.ename,count(*) from d a join d b on a.empno=b.empno group by a.empno", nil, false},
		{"nested outer", "select e.empno,d2.dname,count(*) from constraint_test.emp e left join constraint_test.dept d on e.deptno=d.deptno left join constraint_test.dept d2 on d.deptno=d2.deptno group by e.empno", nil, false},
		{"inactive key", "select e.empno,d.dname,count(*) from constraint_test.emp e left join constraint_test.dept d on e.deptno=d.deptno group by e.empno with rollup", nil, true},
		{"derived sort without limit preserves key", "select empno,ename,sum(sal) from (select empno,ename,sal from constraint_test.emp order by empno) d group by empno", nil, false},
		{"having unknown column returns bad field error", "select empno,sum(sal) from constraint_test.emp group by empno having no_such_col > 0", nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			optimizer := newOnlyFullGroupByTestOptimizer(t, "ONLY_FULL_GROUP_BY")
			if tc.unique != nil {
				table := optimizer.ctxt.tables["emp"]
				require.NotNil(t, table)
				table.Indexes = []*pbplan.IndexDef{{Unique: true, TableExist: true, IndexTableName: "fd_unique", Parts: tc.unique}}
				for _, name := range tc.unique {
					pos := fullGroupByTestColPos(t, table, name)
					table.Cols[pos].Default = &pbplan.Default{NullAbility: true}
					table.Cols[pos].NotNull = false
					table.Cols[pos].Typ.NotNullable = false
				}
			}
			logical, err := runOneStmt(optimizer, t, tc.sql)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, logical.GetQuery())
			if tc.name == "inner ON" || tc.name == "left foreign key" {
				require.True(t, fullGroupByReachableNodeType(logical.GetQuery(), pbplan.Node_AGG))
				require.True(t, fullGroupByReachableNodeType(logical.GetQuery(), pbplan.Node_JOIN))
			}
		})
	}
}

func TestOnlyFullGroupByWhereSingleValueDomainGuards(t *testing.T) {
	for _, tc := range []struct {
		name     string
		setup    func(*testing.T, *MockOptimizer)
		sql      string
		wantCode uint16
	}{
		{
			name: "rejects mixed datetime column equals timestamp const implicit agg",
			setup: func(t *testing.T, opt *MockOptimizer) {
				tbl := opt.ctxt.tables["emp"]
				pos := fullGroupByTestColPos(t, tbl, "hiredate")
				tbl.Cols[pos].Typ = pbplan.Type{Id: int32(types.T_datetime), Scale: 6}
			},
			sql:      "select hiredate, sum(sal) from constraint_test.emp where hiredate = cast(cast('2026-03-08 02:30:00' as datetime(6)) as timestamp(6))",
			wantCode: moerr.ErrAggregateWithoutGroup,
		},
		{
			name: "rejects reversed timestamp const equals datetime column implicit agg",
			setup: func(t *testing.T, opt *MockOptimizer) {
				tbl := opt.ctxt.tables["emp"]
				pos := fullGroupByTestColPos(t, tbl, "hiredate")
				tbl.Cols[pos].Typ = pbplan.Type{Id: int32(types.T_datetime), Scale: 6}
			},
			sql:      "select hiredate, sum(sal) from constraint_test.emp where cast(cast('2026-03-08 02:30:00' as datetime(6)) as timestamp(6)) = hiredate",
			wantCode: moerr.ErrAggregateWithoutGroup,
		},
		{
			name: "rejects mixed datetime column equals timestamp const explicit group by",
			setup: func(t *testing.T, opt *MockOptimizer) {
				tbl := opt.ctxt.tables["emp"]
				pos := fullGroupByTestColPos(t, tbl, "hiredate")
				tbl.Cols[pos].Typ = pbplan.Type{Id: int32(types.T_datetime), Scale: 6}
			},
			sql:      "select deptno, hiredate, sum(sal) from constraint_test.emp where hiredate = cast(cast('2026-03-08 02:30:00' as datetime(6)) as timestamp(6)) group by deptno",
			wantCode: moerr.ErrUngroupedColumn,
		},
		{
			name: "rejects mixed datetime pk equals timestamp const payload propagation",
			setup: func(t *testing.T, opt *MockOptimizer) {
				tbl := opt.ctxt.tables["emp"]
				pos := fullGroupByTestColPos(t, tbl, "empno")
				tbl.Cols[pos].Typ = pbplan.Type{Id: int32(types.T_datetime), Scale: 6, NotNullable: true}
			},
			sql:      "select ename, sum(sal) from constraint_test.emp where empno = cast(cast('2026-03-08 02:30:00' as datetime(6)) as timestamp(6))",
			wantCode: moerr.ErrAggregateWithoutGroup,
		},
		{
			name: "rejects reversed timestamp const equals datetime pk payload propagation",
			setup: func(t *testing.T, opt *MockOptimizer) {
				tbl := opt.ctxt.tables["emp"]
				pos := fullGroupByTestColPos(t, tbl, "empno")
				tbl.Cols[pos].Typ = pbplan.Type{Id: int32(types.T_datetime), Scale: 6, NotNullable: true}
			},
			sql:      "select ename, sum(sal) from constraint_test.emp where cast(cast('2026-03-08 02:30:00' as datetime(6)) as timestamp(6)) = empno",
			wantCode: moerr.ErrAggregateWithoutGroup,
		},
		{
			name: "allows same-domain datetime column equals datetime const",
			setup: func(t *testing.T, opt *MockOptimizer) {
				tbl := opt.ctxt.tables["emp"]
				pos := fullGroupByTestColPos(t, tbl, "hiredate")
				tbl.Cols[pos].Typ = pbplan.Type{Id: int32(types.T_datetime), Scale: 6}
			},
			sql: "select hiredate, sum(sal) from constraint_test.emp where hiredate = cast('2026-03-08 02:30:00' as datetime(6))",
		},
		{
			name: "allows same-domain datetime column equals string literal",
			setup: func(t *testing.T, opt *MockOptimizer) {
				tbl := opt.ctxt.tables["emp"]
				pos := fullGroupByTestColPos(t, tbl, "hiredate")
				tbl.Cols[pos].Typ = pbplan.Type{Id: int32(types.T_datetime), Scale: 6}
			},
			sql: "select hiredate, sum(sal) from constraint_test.emp where hiredate = '2026-03-08 02:30:00'",
		},
		{
			name: "allows same-domain datetime pk equals datetime const payload propagation",
			setup: func(t *testing.T, opt *MockOptimizer) {
				tbl := opt.ctxt.tables["emp"]
				pos := fullGroupByTestColPos(t, tbl, "empno")
				tbl.Cols[pos].Typ = pbplan.Type{Id: int32(types.T_datetime), Scale: 6, NotNullable: true}
			},
			sql: "select ename, sum(sal) from constraint_test.emp where empno = cast('2026-03-08 02:30:00' as datetime(6))",
		},
		{
			name: "rejects float single-value equality due to signed zero",
			setup: func(t *testing.T, opt *MockOptimizer) {
				tbl := opt.ctxt.tables["emp"]
				pos := fullGroupByTestColPos(t, tbl, "comm")
				tbl.Cols[pos].Typ = pbplan.Type{Id: int32(types.T_float64)}
			},
			sql:      "select comm, sum(sal) from constraint_test.emp where comm = 0.0",
			wantCode: moerr.ErrAggregateWithoutGroup,
		},
		{
			name: "rejects char pad-space single-value equality",
			setup: func(t *testing.T, opt *MockOptimizer) {
				tbl := opt.ctxt.tables["emp"]
				pos := fullGroupByTestColPos(t, tbl, "job")
				tbl.Cols[pos].Typ = pbplan.Type{Id: int32(types.T_char), Width: 10}
			},
			sql:      "select job, sum(sal) from constraint_test.emp where job = 'clerk'",
			wantCode: moerr.ErrAggregateWithoutGroup,
		},
		{
			name: "rejects collated varchar general_ci single-value equality",
			setup: func(t *testing.T, opt *MockOptimizer) {
				tbl := opt.ctxt.tables["emp"]
				tbl.Indexes = nil
				pos := fullGroupByTestColPos(t, tbl, "job")
				tbl.Cols[pos].Typ = pbplan.Type{Id: int32(types.T_varchar), Width: 10, EnumEncoding: uint32(types.CharsetUTF8)}
			},
			sql:      "select job, sum(sal) from constraint_test.emp where job = 'clerk'",
			wantCode: moerr.ErrAggregateWithoutGroup,
		},
		{
			name: "rejects collated varchar utf8mb4_bin pad-space single-value equality",
			setup: func(t *testing.T, opt *MockOptimizer) {
				tbl := opt.ctxt.tables["emp"]
				tbl.Indexes = nil
				pos := fullGroupByTestColPos(t, tbl, "job")
				tbl.Cols[pos].Typ = pbplan.Type{Id: int32(types.T_varchar), Width: 10, EnumEncoding: uint32(types.CharsetUTF8MB4Bin)}
			},
			sql:      "select job, sum(sal) from constraint_test.emp where job = 'clerk'",
			wantCode: moerr.ErrAggregateWithoutGroup,
		},
		{
			name: "rejects non-reversible set display single-value equality",
			setup: func(t *testing.T, opt *MockOptimizer) {
				tbl := opt.ctxt.tables["emp"]
				pos := fullGroupByTestColPos(t, tbl, "job")
				tbl.Cols[pos].Typ = pbplan.Type{Id: int32(types.T_uint64), Enumvalues: ",clerk"}
			},
			sql:      "select job, sum(sal) from constraint_test.emp where job = 'clerk'",
			wantCode: moerr.ErrAggregateWithoutGroup,
		},
		{
			name: "rejects non-reversible set numeric bitmap single-value equality",
			setup: func(t *testing.T, opt *MockOptimizer) {
				tbl := opt.ctxt.tables["emp"]
				pos := fullGroupByTestColPos(t, tbl, "job")
				tbl.Cols[pos].Typ = pbplan.Type{Id: int32(types.T_uint64), Enumvalues: ",clerk"}
			},
			sql:      "select job, sum(sal) from constraint_test.emp where job = cast(1 as unsigned)",
			wantCode: moerr.ErrAggregateWithoutGroup,
		},
		{
			name: "allows reversible set numeric bitmap equality lhs implicit agg",
			setup: func(t *testing.T, opt *MockOptimizer) {
				tbl := opt.ctxt.tables["emp"]
				pos := fullGroupByTestColPos(t, tbl, "job")
				tbl.Cols[pos].Typ = pbplan.Type{Id: int32(types.T_uint64), Enumvalues: "a,b"}
			},
			sql: "select job, sum(sal) from constraint_test.emp where job = cast(1 as unsigned)",
		},
		{
			name: "allows reversible set numeric bitmap equality rhs implicit agg",
			setup: func(t *testing.T, opt *MockOptimizer) {
				tbl := opt.ctxt.tables["emp"]
				pos := fullGroupByTestColPos(t, tbl, "job")
				tbl.Cols[pos].Typ = pbplan.Type{Id: int32(types.T_uint64), Enumvalues: "a,b"}
			},
			sql: "select job, sum(sal) from constraint_test.emp where cast(1 as unsigned) = job",
		},
		{
			name: "allows reversible set numeric bitmap equality across select having order window",
			setup: func(t *testing.T, opt *MockOptimizer) {
				tbl := opt.ctxt.tables["emp"]
				pos := fullGroupByTestColPos(t, tbl, "job")
				tbl.Cols[pos].Typ = pbplan.Type{Id: int32(types.T_uint64), Enumvalues: "a,b"}
			},
			sql: "select deptno, job, first_value(job) over (partition by job order by job), sum(sal) from constraint_test.emp where job = cast(1 as unsigned) group by deptno having job = 'a' order by job",
		},
		{
			name: "allows reversible set numeric bitmap equality across join",
			setup: func(t *testing.T, opt *MockOptimizer) {
				tbl := opt.ctxt.tables["emp"]
				pos := fullGroupByTestColPos(t, tbl, "job")
				tbl.Cols[pos].Typ = pbplan.Type{Id: int32(types.T_uint64), Enumvalues: "a,b"}
			},
			sql: "select e.deptno, e.job, d.dname, sum(e.sal) from constraint_test.emp e join constraint_test.dept d on e.deptno = d.deptno where e.job = cast(1 as unsigned) group by e.deptno",
		},
		{
			name: "allows reversible set textual equality positive control",
			setup: func(t *testing.T, opt *MockOptimizer) {
				tbl := opt.ctxt.tables["emp"]
				pos := fullGroupByTestColPos(t, tbl, "job")
				tbl.Cols[pos].Typ = pbplan.Type{Id: int32(types.T_uint64), Enumvalues: "a,b"}
			},
			sql: "select job, sum(sal) from constraint_test.emp where job = 'a'",
		},
		{
			name: "rejects reversible set wrapped expression equality",
			setup: func(t *testing.T, opt *MockOptimizer) {
				tbl := opt.ctxt.tables["emp"]
				pos := fullGroupByTestColPos(t, tbl, "job")
				tbl.Cols[pos].Typ = pbplan.Type{Id: int32(types.T_uint64), Enumvalues: "a,b"}
			},
			sql:      "select job, sum(sal) from constraint_test.emp where job + 0 = cast(1 as unsigned)",
			wantCode: moerr.ErrAggregateWithoutGroup,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opt := newOnlyFullGroupByTestOptimizer(t, "ONLY_FULL_GROUP_BY")
			if tc.setup != nil {
				tc.setup(t, opt)
			}
			_, err := runOneStmt(opt, t, tc.sql)
			if tc.wantCode != 0 {
				require.Error(t, err)
				require.True(t, moerr.IsMoErrCode(err, tc.wantCode), "got %v, want code %d", err, tc.wantCode)
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestOnlyFullGroupByOuterJoinResidualRawValueProof(t *testing.T) {
	for _, tc := range []struct {
		name    string
		setup   func(*testing.T, *MockOptimizer)
		sql     string
		wantErr bool
	}{
		{
			name: "left join rejects collated varchar general_ci group key in residual",
			setup: func(t *testing.T, opt *MockOptimizer) {
				tbl := opt.ctxt.tables["emp"]
				tbl.Indexes = nil
				pos := fullGroupByTestColPos(t, tbl, "job")
				tbl.Cols[pos].Typ = pbplan.Type{Id: int32(types.T_varchar), Width: 10, EnumEncoding: uint32(types.CharsetUTF8)}
			},
			sql:     "select e.deptno, d.dname, count(*) from constraint_test.emp e left join constraint_test.dept d on e.deptno = d.deptno and length(e.job) = 1 group by e.deptno, e.job",
			wantErr: true,
		},
		{
			name: "right join rejects collated varchar general_ci group key in residual",
			setup: func(t *testing.T, opt *MockOptimizer) {
				tbl := opt.ctxt.tables["emp"]
				tbl.Indexes = nil
				pos := fullGroupByTestColPos(t, tbl, "job")
				tbl.Cols[pos].Typ = pbplan.Type{Id: int32(types.T_varchar), Width: 10, EnumEncoding: uint32(types.CharsetUTF8)}
			},
			sql:     "select e.deptno, d.dname, count(*) from constraint_test.dept d right join constraint_test.emp e on e.deptno = d.deptno and length(e.job) = 1 group by e.deptno, e.job",
			wantErr: true,
		},
		{
			name: "left join rejects collated varchar utf8mb4_bin pad-space group key in residual",
			setup: func(t *testing.T, opt *MockOptimizer) {
				tbl := opt.ctxt.tables["emp"]
				tbl.Indexes = nil
				pos := fullGroupByTestColPos(t, tbl, "job")
				tbl.Cols[pos].Typ = pbplan.Type{Id: int32(types.T_varchar), Width: 10, EnumEncoding: uint32(types.CharsetUTF8MB4Bin)}
			},
			sql:     "select e.deptno, d.dname, count(*) from constraint_test.emp e left join constraint_test.dept d on e.deptno = d.deptno and length(e.job) = 1 group by e.deptno, e.job",
			wantErr: true,
		},
		{
			name: "derived left join rejects collated varchar group key in residual",
			setup: func(t *testing.T, opt *MockOptimizer) {
				tbl := opt.ctxt.tables["emp"]
				tbl.Indexes = nil
				pos := fullGroupByTestColPos(t, tbl, "job")
				tbl.Cols[pos].Typ = pbplan.Type{Id: int32(types.T_varchar), Width: 10, EnumEncoding: uint32(types.CharsetUTF8)}
			},
			sql:     "select e.deptno, d.dname, count(*) from (select deptno, job from constraint_test.emp) e left join constraint_test.dept d on e.deptno = d.deptno and length(e.job) = 1 group by e.deptno, e.job",
			wantErr: true,
		},
		{
			name: "nested left join rejects collated varchar group key in residual",
			setup: func(t *testing.T, opt *MockOptimizer) {
				tbl := opt.ctxt.tables["emp"]
				tbl.Indexes = nil
				pos := fullGroupByTestColPos(t, tbl, "job")
				tbl.Cols[pos].Typ = pbplan.Type{Id: int32(types.T_varchar), Width: 10, EnumEncoding: uint32(types.CharsetUTF8)}
			},
			sql:     "select e.deptno, d2.dname, count(*) from constraint_test.emp e left join constraint_test.dept d on e.deptno = d.deptno and length(e.job) = 1 left join constraint_test.dept d2 on d.deptno = d2.deptno group by e.deptno, e.job",
			wantErr: true,
		},
		{
			name: "left join rejects char pad-space group key in residual",
			setup: func(t *testing.T, opt *MockOptimizer) {
				tbl := opt.ctxt.tables["emp"]
				tbl.Indexes = nil
				pos := fullGroupByTestColPos(t, tbl, "job")
				tbl.Cols[pos].Typ = pbplan.Type{Id: int32(types.T_char), Width: 10}
			},
			sql:     "select e.deptno, d.dname, count(*) from constraint_test.emp e left join constraint_test.dept d on e.deptno = d.deptno and length(e.job) = 1 group by e.deptno, e.job",
			wantErr: true,
		},
		{
			name: "left join rejects float group key in residual",
			setup: func(t *testing.T, opt *MockOptimizer) {
				tbl := opt.ctxt.tables["emp"]
				pos := fullGroupByTestColPos(t, tbl, "comm")
				tbl.Cols[pos].Typ = pbplan.Type{Id: int32(types.T_float64)}
			},
			sql:     "select e.deptno, d.dname, count(*) from constraint_test.emp e left join constraint_test.dept d on e.deptno = d.deptno and e.comm = 0.0 group by e.deptno, e.comm",
			wantErr: true,
		},
		{
			name: "duplicate projection of collated column does not prove sibling alias",
			setup: func(t *testing.T, opt *MockOptimizer) {
				tbl := opt.ctxt.tables["emp"]
				tbl.Indexes = nil
				pos := fullGroupByTestColPos(t, tbl, "job")
				tbl.Cols[pos].Typ = pbplan.Type{Id: int32(types.T_varchar), Width: 10, EnumEncoding: uint32(types.CharsetUTF8)}
			},
			sql:     "select j1, j2, count(*) from (select job j1, job j2 from constraint_test.emp) d group by j1",
			wantErr: true,
		},
		{
			name: "left join allows collated residual when preserved pk proves raw column",
			setup: func(t *testing.T, opt *MockOptimizer) {
				tbl := opt.ctxt.tables["emp"]
				tbl.Indexes = nil
				pos := fullGroupByTestColPos(t, tbl, "job")
				tbl.Cols[pos].Typ = pbplan.Type{Id: int32(types.T_varchar), Width: 10, EnumEncoding: uint32(types.CharsetUTF8)}
			},
			sql: "select e.empno, d.dname, count(*) from constraint_test.emp e left join constraint_test.dept d on e.deptno = d.deptno and length(e.job) = 1 group by e.empno",
		},
		{
			name: "right join allows collated residual when preserved pk proves raw column",
			setup: func(t *testing.T, opt *MockOptimizer) {
				tbl := opt.ctxt.tables["emp"]
				tbl.Indexes = nil
				pos := fullGroupByTestColPos(t, tbl, "job")
				tbl.Cols[pos].Typ = pbplan.Type{Id: int32(types.T_varchar), Width: 10, EnumEncoding: uint32(types.CharsetUTF8)}
			},
			sql: "select e.empno, d.dname, count(*) from constraint_test.dept d right join constraint_test.emp e on e.deptno = d.deptno and length(e.job) = 1 group by e.empno",
		},
		{
			name: "cte allows collated residual when preserved pk proves raw column",
			setup: func(t *testing.T, opt *MockOptimizer) {
				tbl := opt.ctxt.tables["emp"]
				tbl.Indexes = nil
				pos := fullGroupByTestColPos(t, tbl, "job")
				tbl.Cols[pos].Typ = pbplan.Type{Id: int32(types.T_varchar), Width: 10, EnumEncoding: uint32(types.CharsetUTF8)}
			},
			sql: "with e as (select empno, deptno, job from constraint_test.emp) select e.empno, d.dname, count(*) from e left join constraint_test.dept d on e.deptno = d.deptno and length(e.job) = 1 group by e.empno",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opt := newOnlyFullGroupByTestOptimizer(t, "ONLY_FULL_GROUP_BY")
			if tc.setup != nil {
				tc.setup(t, opt)
			}
			_, err := runOneStmt(opt, t, tc.sql)
			if tc.wantErr {
				require.Error(t, err)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrUngroupedColumn), "got %v", err)
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestOnlyFullGroupByPrimaryKeyComponentEligibility(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*testing.T, *pbplan.TableDef)
		sql    string
	}{
		{
			name: "single stored generated pk direct rejected",
			mutate: func(t *testing.T, tbl *pbplan.TableDef) {
				pos := fullGroupByTestColPos(t, tbl, "empno")
				tbl.Cols[pos].GeneratedCol = &pbplan.GeneratedCol{IsStored: true, OriginString: "deptno * 2"}
			},
			sql: "select empno, ename, count(*) from constraint_test.emp group by empno",
		},
		{
			name: "single stored generated pk derived rejected",
			mutate: func(t *testing.T, tbl *pbplan.TableDef) {
				pos := fullGroupByTestColPos(t, tbl, "empno")
				tbl.Cols[pos].GeneratedCol = &pbplan.GeneratedCol{IsStored: true, OriginString: "deptno * 2"}
			},
			sql: "select empno, ename, count(*) from (select empno, ename from constraint_test.emp) d group by empno",
		},
		{
			name: "composite stored generated pk direct rejected",
			mutate: func(t *testing.T, tbl *pbplan.TableDef) {
				pos1 := fullGroupByTestColPos(t, tbl, "empno")
				pos2 := fullGroupByTestColPos(t, tbl, "deptno")
				tbl.Cols[pos2].Default = &pbplan.Default{NullAbility: false}
				tbl.Cols[pos2].GeneratedCol = &pbplan.GeneratedCol{IsStored: true, OriginString: "mgr + 1"}
				tbl.Pkey = &pbplan.PrimaryKeyDef{
					PkeyColName: "__mo_cpkey_col",
					Names:       []string{tbl.Cols[pos1].Name, tbl.Cols[pos2].Name},
				}
			},
			sql: "select empno, deptno, ename, count(*) from constraint_test.emp group by empno, deptno",
		},
		{
			name: "composite stored generated pk derived rejected",
			mutate: func(t *testing.T, tbl *pbplan.TableDef) {
				pos1 := fullGroupByTestColPos(t, tbl, "empno")
				pos2 := fullGroupByTestColPos(t, tbl, "deptno")
				tbl.Cols[pos2].Default = &pbplan.Default{NullAbility: false}
				tbl.Cols[pos2].GeneratedCol = &pbplan.GeneratedCol{IsStored: true, OriginString: "mgr + 1"}
				tbl.Pkey = &pbplan.PrimaryKeyDef{
					PkeyColName: "__mo_cpkey_col",
					Names:       []string{tbl.Cols[pos1].Name, tbl.Cols[pos2].Name},
				}
			},
			sql: "select empno, deptno, ename, count(*) from (select empno, deptno, ename from constraint_test.emp) d group by empno, deptno",
		},
		{
			name: "nullable pk component direct rejected",
			mutate: func(t *testing.T, tbl *pbplan.TableDef) {
				pos := fullGroupByTestColPos(t, tbl, "empno")
				tbl.Cols[pos].Default = &pbplan.Default{NullAbility: true}
			},
			sql: "select empno, ename, count(*) from constraint_test.emp group by empno",
		},
		{
			name: "nullable pk component derived rejected",
			mutate: func(t *testing.T, tbl *pbplan.TableDef) {
				pos := fullGroupByTestColPos(t, tbl, "empno")
				tbl.Cols[pos].Default = &pbplan.Default{NullAbility: true}
			},
			sql: "select empno, ename, count(*) from (select empno, ename from constraint_test.emp) d group by empno",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opt := newOnlyFullGroupByTestOptimizer(t, "ONLY_FULL_GROUP_BY")
			tbl := opt.ctxt.tables["emp"]
			require.NotNil(t, tbl)
			tc.mutate(t, tbl)
			_, err := runOneStmt(opt, t, tc.sql)
			require.Error(t, err)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrUngroupedColumn), "got %v", err)
		})
	}
}

func TestOnlyFullGroupByNonAggregateHavingSemantics(t *testing.T) {
	for _, tc := range []struct {
		name     string
		sqlMode  string
		sql      string
		wantAgg  bool
		wantCode uint16
		wantErr  bool
	}{
		{
			name:    "nonaggregate having keeps row-level filter without agg",
			sqlMode: "ONLY_FULL_GROUP_BY",
			sql:     "select deptno from constraint_test.emp where deptno = 7 having deptno > 0",
			wantAgg: false,
		},
		{
			name:    "nonaggregate having with extra column keeps row-level filter without agg",
			sqlMode: "ONLY_FULL_GROUP_BY",
			sql:     "select deptno, ename from constraint_test.emp where deptno = 7 having deptno > 0",
			wantAgg: false,
		},
		{
			name:    "nonaggregate having with order by keeps row-level filter without agg",
			sqlMode: "ONLY_FULL_GROUP_BY",
			sql:     "select deptno from constraint_test.emp where deptno = 7 having deptno > 0 order by deptno",
			wantAgg: false,
		},
		{
			name:    "nonaggregate having with select alias keeps row-level filter without agg",
			sqlMode: "ONLY_FULL_GROUP_BY",
			sql:     "select deptno as x from constraint_test.emp where deptno = 7 having x > 0",
			wantAgg: false,
		},
		{
			name:    "nonaggregate having with window keeps pre-window row filter without agg",
			sqlMode: "ONLY_FULL_GROUP_BY",
			sql:     "select deptno, row_number() over () from constraint_test.emp where deptno = 7 having deptno > 0",
			wantAgg: false,
		},
		{
			name:    "nonaggregate having with aggregate inside subquery stays row-level in outer block",
			sqlMode: "ONLY_FULL_GROUP_BY",
			sql:     "select deptno, ename from constraint_test.emp where deptno = 7 having deptno > (select count(*) from constraint_test.dept)",
			wantAgg: true, // inner scalar subquery has COUNT(*), outer block must accept ungrouped ename without error
		},
		{
			name:    "plain select without having never introduces agg",
			sqlMode: "ONLY_FULL_GROUP_BY",
			sql:     "select deptno, ename from constraint_test.emp where deptno = 7 order by deptno",
			wantAgg: false,
		},
		{
			name:     "nonaggregate having rejects unproved column",
			sqlMode:  "ONLY_FULL_GROUP_BY",
			sql:      "select deptno from constraint_test.emp where deptno = 7 having ename <> ''",
			wantCode: moerr.ErrAggregateWithoutGroup,
		},
		{
			name:     "matrixone native rejects nonaggregate having",
			sqlMode:  "ONLY_FULL_GROUP_BY,MATRIXONE_NATIVE",
			sql:      "select deptno from constraint_test.emp where deptno = 7 having deptno > 0",
			wantCode: moerr.ErrAggregateWithoutGroup,
		},
		{
			name:     "sample query rejects ungrouped having",
			sqlMode:  "ONLY_FULL_GROUP_BY",
			sql:      "select sample(deptno, 1 rows) from constraint_test.emp where deptno = 7 having deptno > 0",
			wantCode: moerr.ErrAggregateWithoutGroup,
		},
		{
			name:    "nonaggregate having invalid subquery returns error",
			sqlMode: "ONLY_FULL_GROUP_BY",
			sql:     "select deptno from constraint_test.emp where deptno = 7 having deptno = (select 1, 2)",
			wantErr: true,
		},
		{
			name:    "having implicit count before single-value column builds agg",
			sqlMode: "ONLY_FULL_GROUP_BY",
			sql:     "select deptno from constraint_test.emp where deptno = 7 having count(*) > 1 and deptno > 0",
			wantAgg: true,
		},
		{
			name:    "having single-value column before implicit count builds agg",
			sqlMode: "ONLY_FULL_GROUP_BY",
			sql:     "select deptno from constraint_test.emp where deptno = 7 having deptno > 0 and count(*) > 1",
			wantAgg: true,
		},
		{
			name:    "select explicit count with having builds agg",
			sqlMode: "ONLY_FULL_GROUP_BY",
			sql:     "select deptno, count(*) from constraint_test.emp where deptno = 7 having deptno > 0",
			wantAgg: true,
		},
		{
			name:    "select alias and explicit count with having builds agg",
			sqlMode: "ONLY_FULL_GROUP_BY",
			sql:     "select deptno as x, count(*) from constraint_test.emp where deptno = 7 having x > 0",
			wantAgg: true,
		},
		{
			name:    "order by explicit count with having builds agg",
			sqlMode: "ONLY_FULL_GROUP_BY",
			sql:     "select deptno from constraint_test.emp where deptno = 7 having deptno > 0 order by count(*)",
			wantAgg: true,
		},
		{
			name:    "explicit group by with having builds agg",
			sqlMode: "ONLY_FULL_GROUP_BY",
			sql:     "select deptno from constraint_test.emp where deptno = 7 group by deptno having deptno > 0",
			wantAgg: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opt := newOnlyFullGroupByTestOptimizer(t, tc.sqlMode)
			p, err := runOneStmt(opt, t, tc.sql)
			if tc.wantCode != 0 {
				require.Error(t, err)
				require.True(t, moerr.IsMoErrCode(err, tc.wantCode), "got %v, want code %d", err, tc.wantCode)
				return
			}
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, p)
			require.Equal(t, tc.wantAgg, fullGroupByReachableNodeType(p.GetQuery(), pbplan.Node_AGG), "unexpected AGG presence for %s", tc.sql)
		})
	}
}

type fullGroupBySQLUdfCompilerContext struct {
	*MockCompilerContext
}

func (c *fullGroupBySQLUdfCompilerContext) ResolveUdf(name string, _ []*pbplan.Expr) (*function.Udf, error) {
	switch strings.ToLower(name) {
	case "r4_hidden_count":
		return &function.Udf{Body: "count(*)", Language: string(tree.SQL)}, nil
	case "r4_subquery_count":
		return &function.Udf{Body: "select count(*) from constraint_test.dept", Language: string(tree.SQL)}, nil
	default:
		return nil, nil
	}
}

func fullGroupByHasFilterAboveAgg(qry *pbplan.Query) bool {
	if qry == nil {
		return false
	}
	var walk func(int32, bool) bool
	walk = func(id int32, seenFilter bool) bool {
		if id < 0 || int(id) >= len(qry.Nodes) {
			return false
		}
		n := qry.Nodes[id]
		if n == nil {
			return false
		}
		if n.NodeType == pbplan.Node_AGG && (seenFilter || len(n.FilterList) > 0) {
			return true
		}
		nextFilter := seenFilter || (n.NodeType == pbplan.Node_FILTER && len(n.FilterList) > 0)
		for _, child := range n.Children {
			if walk(child, nextFilter) {
				return true
			}
		}
		return false
	}
	for _, step := range qry.Steps {
		if walk(step, false) {
			return true
		}
	}
	return false
}

func fullGroupByQueryHasAnyValue(qry *pbplan.Query) bool {
	if qry == nil {
		return false
	}
	for _, n := range qry.Nodes {
		if n == nil || n.NodeType != pbplan.Node_AGG {
			continue
		}
		for _, agg := range n.AggList {
			if fn := agg.GetF(); fn != nil && fn.Func != nil && strings.EqualFold(fn.Func.ObjName, "any_value") {
				return true
			}
		}
	}
	return false
}

func TestOnlyFullGroupBySQLUDFLateAggregateHaving(t *testing.T) {
	for _, tc := range []struct {
		name               string
		sqlMode            string
		sql                string
		wantAgg            bool
		wantFilterAboveAgg bool
		wantAnyValue       bool
		wantCode           uint16
	}{
		{
			name:               "expression udf aggregate in select keeps having filter above agg",
			sqlMode:            "ONLY_FULL_GROUP_BY",
			sql:                "select r4_hidden_count() as c from constraint_test.emp where deptno = 7 having deptno > 10",
			wantAgg:            true,
			wantFilterAboveAgg: true,
			wantAnyValue:       true,
		},
		{
			name:               "expression udf aggregate in having after column ref builds valid post-agg or filter",
			sqlMode:            "ONLY_FULL_GROUP_BY",
			sql:                "select deptno from constraint_test.emp where deptno = 7 having deptno > 0 or r4_hidden_count() > 100",
			wantAgg:            true,
			wantFilterAboveAgg: true,
			wantAnyValue:       true,
		},
		{
			name:               "expression udf aggregate in having before column ref builds valid post-agg or filter",
			sqlMode:            "ONLY_FULL_GROUP_BY",
			sql:                "select deptno from constraint_test.emp where deptno = 7 having r4_hidden_count() > 100 or deptno > 0",
			wantAgg:            true,
			wantFilterAboveAgg: true,
			wantAnyValue:       true,
		},
		{
			name:               "expression udf aggregate in order by materializes having and projection via any_value",
			sqlMode:            "ONLY_FULL_GROUP_BY",
			sql:                "select deptno from constraint_test.emp where deptno = 7 having deptno > 0 order by r4_hidden_count()",
			wantAgg:            true,
			wantFilterAboveAgg: true,
			wantAnyValue:       true,
		},
		{
			name:               "expression udf aggregate in having alone materializes projection via any_value",
			sqlMode:            "ONLY_FULL_GROUP_BY",
			sql:                "select deptno from constraint_test.emp where deptno = 7 having r4_hidden_count() > 0",
			wantAgg:            true,
			wantFilterAboveAgg: true,
			wantAnyValue:       true,
		},
		{
			name:         "expression udf aggregate in order by alone materializes projection via any_value",
			sqlMode:      "ONLY_FULL_GROUP_BY",
			sql:          "select deptno from constraint_test.emp where deptno = 7 order by r4_hidden_count()",
			wantAgg:      true,
			wantAnyValue: true,
		},
		{
			name:     "expression udf aggregate in order by still rejects unproved projected column",
			sqlMode:  "ONLY_FULL_GROUP_BY",
			sql:      "select deptno, ename from constraint_test.emp where deptno = 7 order by r4_hidden_count()",
			wantCode: moerr.ErrAggregateWithoutGroup,
		},
		{
			name:         "correlated exists in having with expression udf aggregate rewrites correlated ref via any_value",
			sqlMode:      "ONLY_FULL_GROUP_BY",
			sql:          "select r4_hidden_count() from constraint_test.emp e where e.deptno = 7 having exists (select 1 from constraint_test.dept d where d.deptno = e.deptno)",
			wantAgg:      true,
			wantAnyValue: true,
		},
		{
			name:     "correlated exists in having rejects unproved outer column even with expression udf aggregate",
			sqlMode:  "ONLY_FULL_GROUP_BY",
			sql:      "select r4_hidden_count() from constraint_test.emp e where e.deptno = 7 having exists (select 1 from constraint_test.dept d where d.dname = e.ename)",
			wantCode: moerr.ErrAggregateWithoutGroup,
		},
		{
			name:         "select-bodied subquery udf keeps outer block non-aggregated without any_value",
			sqlMode:      "ONLY_FULL_GROUP_BY",
			sql:          "select deptno, ename, r4_subquery_count() from constraint_test.emp where deptno = 7 having deptno > 0",
			wantAgg:      true, // inner scalar subquery contains COUNT(*), outer block stays row-level
			wantAnyValue: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opt := newOnlyFullGroupByTestOptimizer(t, tc.sqlMode)
			udfCtx := &fullGroupBySQLUdfCompilerContext{MockCompilerContext: &opt.ctxt}
			stmts, err := mysql.Parse(udfCtx.GetContext(), tc.sql, 1)
			require.NoError(t, err)
			require.Len(t, stmts, 1)
			p, err := BuildPlan(udfCtx, stmts[0], false)
			if tc.wantCode != 0 {
				require.Error(t, err)
				require.True(t, moerr.IsMoErrCode(err, tc.wantCode), "got %v, want code %d", err, tc.wantCode)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, p)
			require.Equal(t, tc.wantAgg, fullGroupByReachableNodeType(p.GetQuery(), pbplan.Node_AGG), "unexpected AGG presence for %s", tc.sql)
			require.Equal(t, tc.wantAnyValue, fullGroupByQueryHasAnyValue(p.GetQuery()), "unexpected any_value presence for %s", tc.sql)
			if tc.wantFilterAboveAgg {
				require.True(t, fullGroupByHasFilterAboveAgg(p.GetQuery()), "expected post-AGG HAVING filter for %s", tc.sql)
			}
		})
	}
}

func fullGroupByReachableJoinType(qry *pbplan.Query, target pbplan.Node_JoinType) bool {
	if qry == nil {
		return false
	}
	visited := make(map[int32]bool)
	var walk func(int32) bool
	walk = func(id int32) bool {
		if id < 0 || int(id) >= len(qry.Nodes) || visited[id] {
			return false
		}
		visited[id] = true
		n := qry.Nodes[id]
		if n == nil {
			return false
		}
		if n.NodeType == pbplan.Node_JOIN && n.JoinType == target {
			return true
		}
		for _, child := range n.Children {
			if walk(child) {
				return true
			}
		}
		return false
	}
	for _, step := range qry.Steps {
		if walk(step) {
			return true
		}
	}
	return false
}

func TestOnlyFullGroupByHavingAnyValueNullabilityRefresh(t *testing.T) {
	for _, tc := range []struct {
		name     string
		sql      string
		wantMark bool
		denyAnti bool
	}{
		{
			name:     "explicit count with abs not in retains null-aware mark join",
			sql:      "select count(*) as c from constraint_test.emp where deptno = 7 having abs(deptno) not in (select deptno from constraint_test.dept)",
			wantMark: true,
			denyAnti: true,
		},
		{
			name:     "expression udf count with abs not in retains null-aware mark join",
			sql:      "select r4_hidden_count() as c from constraint_test.emp where deptno = 7 having abs(deptno) not in (select deptno from constraint_test.dept)",
			wantMark: true,
			denyAnti: true,
		},
		{
			name:     "arithmetic wrapper not in retains null-aware mark join",
			sql:      "select count(*) from constraint_test.emp where deptno = 7 having (deptno + 1) not in (select deptno from constraint_test.dept)",
			wantMark: true,
			denyAnti: true,
		},
		{
			name:     "cast wrapper with not equal all retains null-aware mark join",
			sql:      "select count(*) from constraint_test.emp where deptno = 7 having cast(deptno as bigint) != all (select deptno from constraint_test.dept)",
			wantMark: true,
			denyAnti: true,
		},
		{
			name:     "case wrapper not in retains null-aware mark join",
			sql:      "select count(*) from constraint_test.emp where deptno = 7 having (case when deptno > 0 then 1 else deptno end) not in (select deptno from constraint_test.dept)",
			wantMark: true,
			denyAnti: true,
		},
		{
			name:     "ifnull with widened fallback not in retains null-aware mark join",
			sql:      "select count(*) from constraint_test.emp where deptno = 7 having ifnull(deptno, deptno + 1) not in (select deptno from constraint_test.dept)",
			wantMark: true,
			denyAnti: true,
		},
		{
			name:     "tuple expr list with abs not in retains null-aware mark join",
			sql:      "select count(*) from constraint_test.emp where deptno = 7 having (abs(deptno), 1) not in (select deptno, deptno from constraint_test.dept)",
			wantMark: true,
			denyAnti: true,
		},
		{
			name:     "direct column not in retains null-aware mark join",
			sql:      "select count(*) from constraint_test.emp where deptno = 7 having deptno not in (select deptno from constraint_test.dept)",
			wantMark: true,
			denyAnti: true,
		},
		{
			name:     "window lag over widened input not in retains null-aware mark join",
			sql:      "select count(*), lag(deptno, 1, deptno) over () as lw from constraint_test.emp where deptno = 7 having lw not in (select deptno from constraint_test.dept)",
			wantMark: true,
			denyAnti: true,
		},
		{
			name:     "correlated not in subquery filter refreshes abs nullability and retains mark join",
			sql:      "select count(*) from constraint_test.emp e where e.deptno = 7 having e.deptno not in (select d.deptno from constraint_test.dept d where d.deptno = abs(e.deptno))",
			wantMark: true,
			denyAnti: true,
		},
		{
			name: "correlated scalar subquery refreshes widened outer ref nullability",
			sql:  "select count(*) from constraint_test.emp e where e.deptno = 7 having abs((select e.deptno from constraint_test.dept limit 1)) is null",
		},
		{
			name: "correlated aggregate subquery refreshes widened filter nullability",
			sql:  "select count(*) from constraint_test.emp e where e.deptno = 7 having (select max(d.deptno) from constraint_test.dept d where d.deptno = abs(e.deptno)) is null",
		},
		{
			name:     "window subquery rhs with abs not in retains null-aware mark join",
			sql:      "select count(*) from constraint_test.emp where deptno = 7 having abs(deptno) not in (select first_value(d.deptno) over () from constraint_test.dept d)",
			wantMark: true,
			denyAnti: true,
		},
		{
			name: "correlated nested mark subquery refreshes widened filter nullability",
			sql:  "select count(*) from constraint_test.emp e where e.deptno = 7 having exists (select 1 from constraint_test.dept d where d.deptno = abs(e.deptno) and d.deptno in (select deptno from constraint_test.dept))",
		},
		{
			name: "ifnull with non-null constant fallback builds valid plan",
			sql:  "select count(*) from constraint_test.emp where deptno = 7 having ifnull(deptno, 0) not in (select deptno from constraint_test.dept)",
		},
		{
			name: "negated exists correlated with abs builds valid plan",
			sql:  "select count(*) from constraint_test.emp e where e.deptno = 7 having not exists (select 1 from constraint_test.dept d where d.deptno = abs(e.deptno))",
		},
		{
			name: "is not null and is null over abs build valid post-agg filter",
			sql:  "select count(*) from constraint_test.emp where deptno = 7 having abs(deptno) is not null or abs(deptno) is null",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opt := newOnlyFullGroupByTestOptimizer(t, "ONLY_FULL_GROUP_BY")
			emp := opt.ctxt.tables["emp"]
			require.NotNil(t, emp)
			deptnoPos := fullGroupByTestColPos(t, emp, "deptno")
			emp.Cols[deptnoPos].Default = &pbplan.Default{NullAbility: false}
			emp.Cols[deptnoPos].NotNull = true
			emp.Cols[deptnoPos].Typ.NotNullable = true

			udfCtx := &fullGroupBySQLUdfCompilerContext{MockCompilerContext: &opt.ctxt}
			stmts, err := mysql.Parse(udfCtx.GetContext(), tc.sql, 1)
			require.NoError(t, err)
			require.Len(t, stmts, 1)
			p, err := BuildPlan(udfCtx, stmts[0], false)
			require.NoError(t, err)
			require.NotNil(t, p)
			require.True(t, fullGroupByQueryHasAnyValue(p.GetQuery()), "expected any_value for %s", tc.sql)
			if tc.wantMark {
				require.True(t, fullGroupByReachableJoinType(p.GetQuery(), pbplan.Node_MARK), "expected NULL-aware MARK join for %s", tc.sql)
			}
			if tc.denyAnti {
				require.False(t, fullGroupByReachableJoinType(p.GetQuery(), pbplan.Node_ANTI), "must not convert nullable NOT IN/ALL to ANTI join for %s", tc.sql)
			}
		})
	}
}
