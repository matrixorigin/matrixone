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

package explain

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	plan2 "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func TestGetNodeBasicInfoAdaptiveTop(t *testing.T) {
	for _, verbose := range []bool{false, true} {
		node := &plan2.Node{NodeType: plan2.Node_ADAPTIVE_TOP, NodeId: 3}
		got, err := NewNodeDescriptionImpl(node).GetNodeBasicInfo(context.Background(),
			&ExplainOptions{Format: EXPLAIN_FORMAT_TEXT, Verbose: verbose})
		require.NoError(t, err)
		require.Contains(t, got, "Adaptive Top")
		if verbose {
			require.Contains(t, got, "[3]")
		}
	}
}

func TestGetNodeBasicInfoScalarVectorQuery(t *testing.T) {
	for _, tc := range []struct {
		kind plan2.Node_NodeType
		name string
	}{
		{plan2.Node_VECTOR_QUERY_TOP, "Scalar Vector Query"},
		{plan2.Node_VECTOR_QUERY_SOURCE, "Scalar Vector Source"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, verbose := range []bool{false, true} {
				node := &plan2.Node{NodeType: tc.kind, NodeId: 3}
				got, err := NewNodeDescriptionImpl(node).GetNodeBasicInfo(context.Background(),
					&ExplainOptions{Format: EXPLAIN_FORMAT_TEXT, Verbose: verbose})
				require.NoError(t, err)
				require.Contains(t, got, tc.name)
			}
		})
	}
}

func TestGetNodeBasicInfoApplyType(t *testing.T) {
	tests := []struct {
		name      string
		applyType plan2.Node_ApplyType
		want      string
	}{
		{name: "cross", applyType: plan2.Node_CROSSAPPLY, want: "CROSS APPLY"},
		{name: "outer", applyType: plan2.Node_OUTERAPPLY, want: "OUTER APPLY"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			node := &plan2.Node{NodeType: plan2.Node_APPLY, ApplyType: test.applyType}
			got, err := NewNodeDescriptionImpl(node).GetNodeBasicInfo(
				context.Background(),
				&ExplainOptions{Format: EXPLAIN_FORMAT_TEXT},
			)
			if err != nil {
				t.Fatal(err)
			}
			if got != test.want {
				t.Fatalf("expected %q, got %q", test.want, got)
			}
		})
	}
}

func TestAssertConditionExplainLabel(t *testing.T) {
	node := &plan2.Node{
		NodeType:   plan2.Node_ASSERT,
		FilterList: []*plan2.Expr{plan.MakePlan2BoolConstExprWithType(true)},
	}
	got, err := NewNodeDescriptionImpl(node).GetFilterConditionInfo(
		context.Background(),
		&ExplainOptions{Format: EXPLAIN_FORMAT_TEXT},
	)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(got, "Assert Cond: ") {
		t.Fatalf("expected Assert Cond label, got %q", got)
	}
	labels, err := NewMarshalNodeImpl(node).GetNodeLabels(
		context.Background(),
		&ExplainOptions{Format: EXPLAIN_FORMAT_TEXT},
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(labels) != 1 || labels[0].Name != Label_Assert {
		t.Fatalf("expected one Assert label without duplicate Filter conditions, got %#v", labels)
	}
}

func TestPartitionTopNExplain(t *testing.T) {
	column := func(pos int32) *plan2.Expr {
		return &plan2.Expr{
			Typ:  plan2.Type{Id: int32(types.T_int64)},
			Expr: &plan2.Expr_Col{Col: &plan2.ColRef{RelPos: 0, ColPos: pos, Name: fmt.Sprintf("c%d", pos)}},
		}
	}
	node := &plan2.Node{
		NodeType: plan2.Node_PARTITION,
		OrderBy: []*plan2.OrderBySpec{
			{Expr: column(0)},
			{Expr: column(1), Flag: plan2.OrderBySpec_DESC},
		},
		Limit:            plan.MakePlan2Uint64ConstExprWithType(2),
		PartitionByCount: 1,
	}
	opts := &ExplainOptions{Format: EXPLAIN_FORMAT_TEXT}
	description := NewNodeDescriptionImpl(node)
	name, err := description.GetNodeBasicInfo(context.Background(), opts)
	require.NoError(t, err)
	require.Equal(t, "Partition Top N", name)
	lines, err := description.GetExtraInfo(context.Background(), opts)
	require.NoError(t, err)
	require.Contains(t, lines[0], "Partition Key:")
	require.Contains(t, lines[1], "Sort Key:")
	require.Contains(t, lines, "Limit: 2")

	marshal := NewMarshalNodeImpl(node)
	jsonName, err := marshal.GetNodeName(context.Background())
	require.NoError(t, err)
	require.Equal(t, "Partition Top N", jsonName)
	title, err := marshal.GetNodeTitle(context.Background(), opts)
	require.NoError(t, err)
	require.Contains(t, title, "Partition Keys:")
	require.Contains(t, title, "Sort Keys:")
	require.Contains(t, title, "N: 2")
}

func TestHashPartitionExplain(t *testing.T) {
	node := &plan2.Node{
		NodeType:           plan2.Node_PARTITION,
		PartitionAlgorithm: plan2.Node_PARTITION_ALGORITHM_HASH,
	}
	opts := &ExplainOptions{Format: EXPLAIN_FORMAT_TEXT}
	name, err := NewNodeDescriptionImpl(node).GetNodeBasicInfo(context.Background(), opts)
	require.NoError(t, err)
	require.Equal(t, "Hash Partition", name)
	jsonName, err := NewMarshalNodeImpl(node).GetNodeName(context.Background())
	require.NoError(t, err)
	require.Equal(t, "Hash Partition", jsonName)
}

func TestSingleSql(t *testing.T) {
	// input := "explain verbose SELECT N_REGIONKEY + 2 as a, N_REGIONKEY/2, N_REGIONKEY* N_NATIONKEY, N_REGIONKEY % N_NATIONKEY, N_REGIONKEY - N_NATIONKEY FROM NATION WHERE -N_NATIONKEY < -20"
	//input := "explain verbose SELECT N_REGIONKEY + 2 as a FROM NATION WHERE -N_NATIONKEY < -20"
	// input := "explain verbose select c_custkey from (select c_custkey from CUSTOMER group by c_custkey ) a"
	// input := "explain SELECT N_NAME, N_REGIONKEY FROM NATION WHERE N_REGIONKEY > 0 AND N_NAME LIKE '%AA'"
	// input := "explain verbose SELECT N_NAME, N_REGIONKEY a FROM NATION WHERE N_NATIONKEY > 0 AND N_NATIONKEY < 10"
	//input := "explain verbose SELECT N_NAME, N_REGIONKEY a FROM NATION WHERE N_NATIONKEY > 0 OR N_NATIONKEY < 10"
	//input := "explain verbose select * from part where p_container in ('SM CASE', 'SM BOX', 'SM PACK', 'SM PKG')"
	//input := "explain select abs(N_REGIONKEY) from NATION"
	//input := "explain verbose SELECT l.L_ORDERKEY a FROM CUSTOMER c, ORDERS o, LINEITEM l WHERE c.C_CUSTKEY = o.O_CUSTKEY and l.L_ORDERKEY = o.O_ORDERKEY and o.O_ORDERKEY < 10"
	//input := "explain verbose update emp set sal = sal + 500, comm = 1200 where deptno = 10"
	input := "explain verbose select case when p_type like 'PROMO%' then l_extendedprice * (1 - l_discount) when p_type like 'PRX%' then l_extendedprice * (2 - l_discount) else 0 end from lineitem,part where l_shipdate < date '1996-04-01' + interval '1' month"
	mock := plan.NewMockOptimizer(true, newPlanTestProcess(t))
	err := runOneStmt(mock, t, input)
	if err != nil {
		t.Fatalf("%+v", err)
	}
}

func TestBasicSqlExplain(t *testing.T) {
	sqls := []string{
		"explain verbose SELECT N_NAME, N_REGIONKEY a FROM NATION WHERE N_REGIONKEY > 0 ORDER BY a DESC",
		"explain verbose SELECT N_NAME,N_REGIONKEY, 23 as a FROM NATION",
		"explain verbose SELECT N_NAME, N_REGIONKEY, 23 as a FROM NATION",
		"explain SELECT N_NAME, N_REGIONKEY a FROM NATION WHERE N_NATIONKEY > 0 OR N_NATIONKEY < 10",
		"explain verbose SELECT N_NAME, N_REGIONKEY a FROM NATION WHERE N_NATIONKEY > 0 OR N_NATIONKEY < 10",
		"explain SELECT N_NAME, N_REGIONKEY a FROM NATION WHERE N_NATIONKEY > 0 AND N_NATIONKEY < 10",
		"explain verbose SELECT N_NAME, N_REGIONKEY a FROM NATION WHERE N_NATIONKEY > 0 AND N_NATIONKEY < 10",
		"explain verbose SELECT N_NAME, N_REGIONKEY a FROM NATION WHERE N_NATIONKEY > 0 AND N_NATIONKEY < 10 ORDER BY N_NAME, N_REGIONKEY DESC",
		"explain verbose SELECT count(*) FROM NATION group by N_NAME",
		"explain verbose SELECT N_NAME, MAX(N_REGIONKEY) FROM NATION GROUP BY N_NAME HAVING MAX(N_REGIONKEY) > 10",
		"explain SELECT N_NAME, N_REGIONKEY FROM NATION WHERE N_REGIONKEY > 0 AND N_NAME LIKE '%AA' ORDER BY N_NAME DESC, N_REGIONKEY limit 10",
		"explain SELECT N_NAME, N_REGIONKEY FROM NATION WHERE N_REGIONKEY > 0 AND N_NAME LIKE '%AA' ORDER BY N_NAME DESC, N_REGIONKEY LIMIT 10 offset 20",
		"explain verbose select case when p_type like 'PROMO%' then l_extendedprice * (1 - l_discount) when p_type like 'PRX%' then l_extendedprice * (2 - l_discount) else 0 end from lineitem,part where l_shipdate < date '1996-04-01' + interval '1' month",
		"explain verbose select column_2 from (values row(0, 1, cast('[3, 4, 5]' as vecf32(3)))) as v",
	}
	mockOptimizer := plan.NewMockOptimizer(false, newPlanTestProcess(t))
	runTestShouldPass(mockOptimizer, t, sqls)
}

// Single table query
func TestSingleTableQuery(t *testing.T) {
	sqls := []string{
		"explain verbose SELECT N_NAME, N_REGIONKEY FROM NATION WHERE N_REGIONKEY > 0 AND N_NAME LIKE '%AA' ORDER BY N_NAME DESC, N_REGIONKEY LIMIT 10, 20",
		"explain SELECT N_NAME, N_REGIONKEY FROM NATION WHERE N_REGIONKEY > 0 AND N_NAME LIKE '%AA' ORDER BY N_NAME DESC, N_REGIONKEY LIMIT 10, 20",
		"explain verbose SELECT N_NAME, N_REGIONKEY a FROM NATION WHERE N_REGIONKEY > 0 ORDER BY a DESC",           //test alias
		"explain SELECT N_NAME, N_REGIONKEY a FROM NATION WHERE N_REGIONKEY > 0 ORDER BY a DESC",                   //test alias
		"explain verbose SELECT NATION.N_NAME FROM NATION",                                                         // test alias
		"explain SELECT NATION.N_NAME FROM NATION",                                                                 // test alias
		"explain verbose SELECT * FROM NATION",                                                                     //test star
		"explain SELECT * FROM NATION",                                                                             //test star
		"explain verbose SELECT a.* FROM NATION a",                                                                 //test star
		"explain SELECT a.* FROM NATION a",                                                                         //test star
		"explain verbose SELECT count(*) FROM NATION",                                                              //test star
		"explain SELECT count(*) FROM NATION",                                                                      //test star
		"explain verbose SELECT count(*) FROM NATION group by N_NAME",                                              //test star
		"explain SELECT count(*) FROM NATION group by N_NAME",                                                      //test star
		"explain verbose SELECT N_NAME, MAX(N_REGIONKEY) FROM NATION GROUP BY N_NAME HAVING MAX(N_REGIONKEY) > 10", //test agg
		"explain SELECT N_NAME, MAX(N_REGIONKEY) FROM NATION GROUP BY N_NAME HAVING MAX(N_REGIONKEY) > 10",         //test agg
		"explain verbose SELECT DISTINCT N_NAME FROM NATION limit 10",
		"explain verbose SELECT DISTINCT N_NAME FROM NATION", //test distinct
		"explain SELECT DISTINCT N_NAME FROM NATION",         //test distinct
		"explain verbose SELECT N_REGIONKEY + 2 as a, N_REGIONKEY/2, N_REGIONKEY* N_NATIONKEY, N_REGIONKEY % N_NATIONKEY, N_REGIONKEY - N_NATIONKEY FROM NATION WHERE -N_NATIONKEY < -20", //test more expr
		"explain SELECT N_REGIONKEY + 2 as a, N_REGIONKEY/2, N_REGIONKEY* N_NATIONKEY, N_REGIONKEY % N_NATIONKEY, N_REGIONKEY - N_NATIONKEY FROM NATION WHERE -N_NATIONKEY < -20",         //test more expr
		"explain verbose SELECT N_REGIONKEY FROM NATION where N_REGIONKEY >= N_NATIONKEY or (N_NAME like '%ddd' and N_REGIONKEY >0.5)",                                                    //test more expr
		"explain SELECT N_REGIONKEY FROM NATION where N_REGIONKEY >= N_NATIONKEY or (N_NAME like '%ddd' and N_REGIONKEY >0.5)",                                                            //test more expr
		"explain verbose SELECT N_REGIONKEY FROM NATION where N_REGIONKEY between 2 and 2 OR N_NATIONKEY not between 3 and 10",                                                            //test more expr
		"explain SELECT N_REGIONKEY FROM NATION where N_REGIONKEY between 2 and 2 OR N_NATIONKEY not between 3 and 10",                                                                    //test more expr
		// "explain verbose SELECT N_REGIONKEY FROM NATION where N_REGIONKEY is null and N_NAME is not null",
		// "explain SELECT N_REGIONKEY FROM NATION where N_REGIONKEY is null and N_NAME is not null",
	}
	mockOptimizer := plan.NewMockOptimizer(false, newPlanTestProcess(t))
	runTestShouldPass(mockOptimizer, t, sqls)
}

// Join query
func TestJoinQuery(t *testing.T) {
	sqls := []string{
		"explain SELECT NATION.N_NAME, REGION.R_NAME FROM NATION join REGION on NATION.N_REGIONKEY = REGION.R_REGIONKEY WHERE NATION.N_REGIONKEY > 10 AND NATION.N_NAME > REGION.R_NAME",
		"explain verbose SELECT NATION.N_NAME, REGION.R_NAME FROM NATION join REGION on NATION.N_REGIONKEY = REGION.R_REGIONKEY WHERE NATION.N_REGIONKEY > 10 AND NATION.N_NAME > REGION.R_NAME",
		"explain SELECT NATION.N_NAME, REGION.R_NAME FROM NATION left join REGION on NATION.N_REGIONKEY = REGION.R_REGIONKEY WHERE NATION.N_REGIONKEY > 10 AND NATION.N_NAME > REGION.R_NAME",
		"explain verbose SELECT NATION.N_NAME, REGION.R_NAME FROM NATION left join REGION on NATION.N_REGIONKEY = REGION.R_REGIONKEY WHERE NATION.N_REGIONKEY > 10 AND NATION.N_NAME > REGION.R_NAME",
		// "explain SELECT l.l_orderkey FROM customer c, orders o, lineitem l WHERE c.c_custkey = o.o_custkey and l.l_orderkey = o.o_orderkey and o.o_orderdate < current_date",
		"explain verbose SELECT N_NAME, N_REGIONKEY FROM NATION join REGION on NATION.N_REGIONKEY = REGION.R_REGIONKEY WHERE NATION.N_REGIONKEY > 0",
		"explain SELECT N_NAME, N_REGIONKEY FROM NATION join REGION on NATION.N_REGIONKEY = REGION.R_REGIONKEY WHERE NATION.N_REGIONKEY > 0",
		"explain verbose SELECT N_NAME, NATION2.R_REGIONKEY FROM NATION2 join REGION using(R_REGIONKEY) WHERE NATION2.R_REGIONKEY > 0",
		"explain SELECT N_NAME, NATION2.R_REGIONKEY FROM NATION2 join REGION using(R_REGIONKEY) WHERE NATION2.R_REGIONKEY > 0",
		"explain verbose SELECT N_NAME, NATION2.R_REGIONKEY FROM NATION2 NATURAL JOIN REGION WHERE NATION2.R_REGIONKEY > 0",
		"explain SELECT N_NAME, NATION2.R_REGIONKEY FROM NATION2 NATURAL JOIN REGION WHERE NATION2.R_REGIONKEY > 0",
		"explain verbose SELECT N_NAME FROM NATION NATURAL JOIN REGION", //have no same column name but it's ok
		"explain SELECT N_NAME FROM NATION NATURAL JOIN REGION",
		"explain verbose SELECT N_NAME,N_REGIONKEY FROM NATION a join REGION b on a.N_REGIONKEY = b.R_REGIONKEY WHERE a.N_REGIONKEY > 0",                                    //test alias
		"explain SELECT N_NAME,N_REGIONKEY FROM NATION a join REGION b on a.N_REGIONKEY = b.R_REGIONKEY WHERE a.N_REGIONKEY > 0",                                            //test alias
		"explain verbose SELECT l.L_ORDERKEY a FROM CUSTOMER c, ORDERS o, LINEITEM l WHERE c.C_CUSTKEY = o.O_CUSTKEY and l.L_ORDERKEY = o.O_ORDERKEY and o.O_ORDERKEY < 10", //join three tables
		"explain SELECT l.L_ORDERKEY a FROM CUSTOMER c, ORDERS o, LINEITEM l WHERE c.C_CUSTKEY = o.O_CUSTKEY and l.L_ORDERKEY = o.O_ORDERKEY and o.O_ORDERKEY < 10",         //join three tables
		"explain verbose SELECT c.* FROM CUSTOMER c, ORDERS o, LINEITEM l WHERE c.C_CUSTKEY = o.O_CUSTKEY and l.L_ORDERKEY = o.O_ORDERKEY",                                  //test star
		"explain SELECT c.* FROM CUSTOMER c, ORDERS o, LINEITEM l WHERE c.C_CUSTKEY = o.O_CUSTKEY and l.L_ORDERKEY = o.O_ORDERKEY",
		"explain verbose SELECT * FROM CUSTOMER c, ORDERS o, LINEITEM l WHERE c.C_CUSTKEY = o.O_CUSTKEY and l.L_ORDERKEY = o.O_ORDERKEY", //test star
		"explain SELECT * FROM CUSTOMER c, ORDERS o, LINEITEM l WHERE c.C_CUSTKEY = o.O_CUSTKEY and l.L_ORDERKEY = o.O_ORDERKEY",         //test star
		"explain verbose SELECT a.* FROM NATION a join REGION b on a.N_REGIONKEY = b.R_REGIONKEY WHERE a.N_REGIONKEY > 0",                //test star
		"explain SELECT a.* FROM NATION a join REGION b on a.N_REGIONKEY = b.R_REGIONKEY WHERE a.N_REGIONKEY > 0",
		"explain verbose SELECT * FROM NATION a join REGION b on a.N_REGIONKEY = b.R_REGIONKEY WHERE a.N_REGIONKEY > 0",
		"explain SELECT * FROM NATION a join REGION b on a.N_REGIONKEY = b.R_REGIONKEY WHERE a.N_REGIONKEY > 0",
	}
	mockOptimizer := plan.NewMockOptimizer(false, newPlanTestProcess(t))
	runTestShouldPass(mockOptimizer, t, sqls)
}

// Nested query <no pass>
func TestNestedQuery(t *testing.T) {
	sqls := []string{
		"explain verbose SELECT * FROM NATION where N_REGIONKEY > (select max(R_REGIONKEY) from REGION)",
		//"explain SELECT * FROM NATION where N_REGIONKEY > (select max(R_REGIONKEY) from REGION where R_REGIONKEY < N_REGIONKEY)",
		`explain verbose select
		sum(l_extendedprice) / 7.0 as avg_yearly
	from
		lineitem,
		part
	where
		p_partkey = l_partkey
		and p_brand = 'Brand#54'
		and p_container = 'LG BAG'
		and l_quantity < (
			select
				0.2 * avg(l_quantity)
			from
				lineitem
			where
				l_partkey = p_partkey
		);`, //tpch q17
	}
	mockOptimizer := plan.NewMockOptimizer(false, newPlanTestProcess(t))
	runTestShouldPass(mockOptimizer, t, sqls)
}

// Test Derived Table Query
func TestDerivedTableQuery(t *testing.T) {
	sqls := []string{
		"explain select c_custkey from (select c_custkey from CUSTOMER group by c_custkey ) a",
		"explain verbose select c_custkey from (select c_custkey from CUSTOMER group by c_custkey ) a",
		"explain select c_custkey from (select c_custkey, count(C_NATIONKEY) ff from CUSTOMER group by c_custkey ) a where ff > 0 order by c_custkey",
		"explain verbose select c_custkey from (select c_custkey, count(C_NATIONKEY) ff from CUSTOMER group by c_custkey ) a where ff > 0 order by c_custkey",
		"explain select c_custkey from (select c_custkey, count(C_NATIONKEY) ff from CUSTOMER group by c_custkey ) a join NATION b on a.c_custkey = b.N_REGIONKEY where b.N_NATIONKEY > 10",
		"explain verbose select c_custkey from (select c_custkey, count(C_NATIONKEY) ff from CUSTOMER group by c_custkey ) a join NATION b on a.c_custkey = b.N_REGIONKEY where b.N_NATIONKEY > 10",
		"explain select a.* from (select c_custkey, count(C_NATIONKEY) ff from CUSTOMER group by c_custkey ) a join NATION b on a.c_custkey = b.N_REGIONKEY where b.N_NATIONKEY > 10",
		"explain verbose select a.* from (select c_custkey, count(C_NATIONKEY) ff from CUSTOMER group by c_custkey ) a join NATION b on a.c_custkey = b.N_REGIONKEY where b.N_NATIONKEY > 10",
		"explain select * from (select c_custkey, count(C_NATIONKEY) ff from CUSTOMER group by c_custkey ) a join NATION b on a.c_custkey = b.N_REGIONKEY where b.N_NATIONKEY > 10",
		"explain verbose select * from (select c_custkey, count(C_NATIONKEY) ff from CUSTOMER group by c_custkey ) a join NATION b on a.c_custkey = b.N_REGIONKEY where b.N_NATIONKEY > 10",
	}
	mockOptimizer := plan.NewMockOptimizer(false, newPlanTestProcess(t))
	runTestShouldPass(mockOptimizer, t, sqls)
}

// Collection query
func TestCollectionQuery(t *testing.T) {
	sqls := []string{
		"explain verbose select 2 intersect select 2 union all select 22222",
		"explain verbose select 1 union select 2",
		"explain verbose select 1 union (select 2 union select 3)",
		"explain verbose (select 1 union select 2) union select 3 intersect select 4 order by 1",
		"explain verbose select 1 union select null",
		"explain verbose select n_name from nation intersect select n_name from nation2",
		"explain verbose select n_name from nation minus select n_name from nation2",
		"explain verbose select 1 union select 2 intersect select 2 union all select 1.1 minus select 22222",
		"explain verbose select 1 as a union select 2 order by a limit 1",
		"explain verbose select n_name from nation union select n_comment from nation order by n_name",
		"explain verbose with qn (foo, bar) as (select 1 as col, 2 as coll union select 4, 5) select qn1.bar from qn qn1",
		"explain verbose select n_name, n_comment from nation union all select n_name, n_comment from nation2",
		"explain verbose select n_name from nation intersect all select n_name from nation2",
		"explain verbose SELECT distinct(l.L_ORDERKEY) FROM LINEITEM AS l WHERE l.L_SHIPINSTRUCT='DELIVER IN PERSON' UNION SELECT distinct(l.L_ORDERKEY) FROM LINEITEM AS l WHERE l.L_SHIPMODE='AIR' OR  l.L_SHIPMODE='AIR REG'",
		"explain verbose SELECT distinct(l.L_ORDERKEY) FROM LINEITEM AS l WHERE l.L_SHIPMODE IN ('AIR','AIR REG') EXCEPT SELECT distinct(l.L_ORDERKEY) FROM LINEITEM AS l WHERE l.L_SHIPINSTRUCT='DELIVER IN PERSON'",
	}
	mockOptimizer := plan.NewMockOptimizer(false, newPlanTestProcess(t))
	runTestShouldPass(mockOptimizer, t, sqls)
}

func TestDMLInsert(t *testing.T) {
	sqls := []string{
		//"explain INSERT NATION VALUES (1, 'NAME1',21, 'COMMENT1'), (2, 'NAME2', 22, 'COMMENT2')",
		//"explain verbose INSERT NATION VALUES (1, 'NAME1',21, 'COMMENT1'), (2, 'NAME2', 22, 'COMMENT2')",
		//"explain INSERT NATION (N_NATIONKEY, N_REGIONKEY, N_NAME) VALUES (1, 21, 'NAME1'), (2, 22, 'NAME2')",
		//"explain verbose INSERT NATION (N_NATIONKEY, N_REGIONKEY, N_NAME) VALUES (1, 21, 'NAME1'), (2, 22, 'NAME2')",
		"explain INSERT INTO NATION SELECT * FROM NATION2",
		"explain verbose INSERT INTO NATION SELECT * FROM NATION2",
		"explain verbose insert ignore into nation select * from nation2",
		"explain verbose insert into nation select * from nation2 on duplicate key update n_comment = n_name",
	}
	mockOptimizer := plan.NewMockOptimizer(false, newPlanTestProcess(t))
	runTestShouldPass(mockOptimizer, t, sqls)
}

func TestDMLUpdate(t *testing.T) {
	sqls := []string{
		"explain UPDATE NATION SET N_NAME ='U1', N_REGIONKEY=2",
		"explain verbose UPDATE NATION SET N_NAME ='U1', N_REGIONKEY=2",
		"explain UPDATE NATION SET N_NAME ='U1', N_REGIONKEY=2 WHERE N_NATIONKEY > 10 LIMIT 20",
		"explain verbose UPDATE NATION SET N_NAME ='U1', N_REGIONKEY=2 WHERE N_NATIONKEY > 10 LIMIT 20",
		"explain UPDATE NATION SET N_NAME ='U1', N_REGIONKEY=N_REGIONKEY+2 WHERE N_NATIONKEY > 10 LIMIT 20",
		"explain verbose UPDATE NATION SET N_NAME ='U1', N_REGIONKEY=N_REGIONKEY+2 WHERE N_NATIONKEY > 10 LIMIT 20",
	}
	mockOptimizer := plan.NewMockOptimizer(true, newPlanTestProcess(t))
	runTestShouldPass(mockOptimizer, t, sqls)
}

func TestDMLDelete(t *testing.T) {
	sqls := []string{
		"explain DELETE FROM NATION",
		"explain verbose DELETE FROM NATION",
		"explain DELETE FROM NATION WHERE N_NATIONKEY > 10",
		"explain verbose DELETE FROM NATION WHERE N_NATIONKEY > 10",
		"explain DELETE FROM NATION WHERE N_NATIONKEY > 10 LIMIT 20",
		"explain verbose DELETE FROM NATION WHERE N_NATIONKEY > 10 LIMIT 20",
		"explain verbose DELETE FROM a1, a2 USING NATION AS a1 INNER JOIN NATION2 AS a2 WHERE a1.N_NATIONKEY=a2.N_NATIONKEY",
		"explain verbose UPDATE NATION,REGION set NATION.N_REGIONKEY = REGION.R_REGIONKEY WHERE REGION.R_NAME = 'AAA'",
		"explain verbose UPDATE NATION SET N_NAME ='U1', N_REGIONKEY=N_REGIONKEY+2 WHERE N_NATIONKEY > 10 LIMIT 20",
		"explain verbose UPDATE NATION,NATION2 SET NATION.N_NAME ='U1',NATION2.N_NATIONKEY=15 WHERE NATION.N_NATIONKEY = NATION2.N_NATIONKEY",
	}
	mockOptimizer := plan.NewMockOptimizer(true, newPlanTestProcess(t))
	runTestShouldPass(mockOptimizer, t, sqls)
}

func TestSystemVariableAndUserVariable(t *testing.T) {
	sqls := []string{
		"explain verbose select @@autocommit from NATION",
		"explain verbose select @@global.autocommit from NATION",
		"explain verbose select @@session.autocommit from NATION",
		"explain verbose select @@autocommit,N_NAME, N_REGIONKEY from NATION",
		"explain verbose select @@global.autocommit,N_NAME, N_REGIONKEY from NATION",
		"explain verbose select @@session.autocommit,N_NAME, N_REGIONKEY from NATION",
		"explain verbose select @val from NATION",
		"explain verbose select @val,@a,@b from NATION",
		"explain verbose select @val,N_NAME, N_REGIONKEY from NATION",
		"explain verbose select @@session.autocommit,@val from NATION",
		"explain verbose select @@session.autocommit,@val,N_NAME from NATION",
	}
	mockOptimizer := plan.NewMockOptimizer(false, newPlanTestProcess(t))
	runTestShouldPass(mockOptimizer, t, sqls)
}

func TestStoredProcedureVariableNames(t *testing.T) {
	scopes := []map[string]any{{"x": int64(2)}}
	ctx := context.WithValue(t.Context(), defines.VarScopeKey{}, &scopes)
	ctx = context.WithValue(ctx, defines.InSp{}, true)
	binder := plan.NewDefaultBinder(ctx, nil, nil, plan2.Type{}, nil)
	local, err := binder.BindExpr(tree.NewUnresolvedColName("x"), 0, false)
	require.NoError(t, err)
	user, err := binder.BindExpr(&tree.VarExpr{Name: "x"}, 0, false)
	require.NoError(t, err)
	require.NotEqual(t, local.GetV().Name, user.GetV().Name)
	labels, err := GetExprsLabelValue(ctx, []*plan2.Expr{local, user}, NewExplainDefaultOptions())
	require.NoError(t, err)
	require.Equal(t, []string{"x", "@x"}, labels)
	_, err = binder.BindExpr(&tree.VarExpr{Name: local.GetV().Name}, 0, false)
	require.ErrorContains(t, err, "invalid variable name")
}

// test index table
func TestSingleTableDeleteSQL(t *testing.T) {
	sqls := []string{
		"explain verbose DELETE FROM emp where sal > 2000",
		"explain verbose delete from emp t1 where t1.sal > 2000",
		"explain verbose delete from emp where empno > 3000",
		"explain verbose delete from emp where ename = 'SMITH'",
		"explain verbose delete from dept where deptno = 10",
		"explain verbose delete from dept where dname = 'RESEARCH'",
		"explain verbose delete from dept where deptno = 10 order by dname limit 1",
		"explain verbose delete from emp where deptno = 20 order by sal limit 2",
		"explain verbose delete from emp where empno > 7800 order by empno limit 2",
	}
	mockOptimizer := plan.NewMockOptimizer(true, newPlanTestProcess(t))
	runTestShouldPass(mockOptimizer, t, sqls)
}

// Composite unique index
func TestCompositeUniqueIndexTableDeleteSQL(t *testing.T) {
	sqls := []string{
		"explain verbose delete from employees where sal > 2000",
		"explain verbose delete from employees t1 where t1.sal > 2000",
		"explain verbose delete from employees where empno > 3000",
		"explain verbose delete from employees where ename = 'SMITH'",
		"explain verbose delete from employees where empno = 7698",
		"explain verbose delete from employees where empno = 7698 and ename = 'BLAKE'",
		"explain verbose delete from employees where deptno = 20 order by sal limit 2",
		"explain verbose delete from employees where empno > 7800 order by empno limit 2",
		"explain verbose delete employees, dept from employees, dept where employees.deptno = dept.deptno and sal > 2000",
		"explain verbose DELETE FROM employees, dept USING employees INNER JOIN dept WHERE employees.deptno = dept.deptno",
	}
	mockOptimizer := plan.NewMockOptimizer(true, newPlanTestProcess(t))
	runTestShouldPass(mockOptimizer, t, sqls)
}

func TestMultiTableDeleteSQL(t *testing.T) {
	sqls := []string{
		"explain verbose delete emp,dept from emp ,dept where emp.deptno = dept.deptno and emp.deptno = 10",
		"explain verbose delete emp,dept from emp ,dept where emp.deptno = dept.deptno and sal > 2000",
		"explain verbose delete t1,t2  from emp as t1,dept as t2 where t1.deptno = t2.deptno and t1.deptno = 10",
		"explain verbose delete t1,dept from emp as t1,dept where t1.deptno = dept.deptno and t1.deptno = 10",
		"explain verbose delete emp,dept from emp ,dept where emp.deptno = dept.deptno and empno > 7800",
		"explain verbose delete emp,dept from emp ,dept where emp.deptno = dept.deptno and empno = 7839",
		"explain verbose DELETE FROM emp, dept USING emp INNER JOIN dept WHERE emp.deptno = dept.deptno",
	}
	mockOptimizer := plan.NewMockOptimizer(true, newPlanTestProcess(t))
	runTestShouldPass(mockOptimizer, t, sqls)
}

func TestGetUpdateCtxInfo(t *testing.T) {
	// Create a test node with update context containing partition columns
	node := &plan2.Node{
		UpdateCtxList: []*plan2.UpdateCtx{
			{
				TableDef: &plan.TableDef{
					Name: "test_table",
				},
				PartitionCols: []plan.ColRef{
					{
						RelPos: 0,
						ColPos: 0,
						Name:   "partition_col1",
					},
					{
						RelPos: 0,
						ColPos: 1,
						Name:   "partition_col2",
					},
				},
			},
		},
	}

	// Create node description implementation
	ndesc := NewNodeDescriptionImpl(node)

	// Create explain options
	options := &ExplainOptions{
		Format: EXPLAIN_FORMAT_TEXT,
	}

	// Get update context info
	lines, err := ndesc.GetUpdateCtxInfo(context.Background(), options)
	if err != nil {
		t.Fatalf("GetUpdateCtxInfo failed: %v", err)
	}

	// Verify the output
	if len(lines) != 1 {
		t.Fatalf("Expected 1 line of output, got %d", len(lines))
	}

	expectedOutput := "Table: test_table Partition Columns: partition_col1, partition_col2"
	if lines[0] != expectedOutput {
		t.Fatalf("Expected output: %s\nGot: %s", expectedOutput, lines[0])
	}
}

func runTestShouldPass(opt plan.Optimizer, t *testing.T, sqls []string) {
	for _, sql := range sqls {
		err := runOneStmt(opt, t, sql)
		if err != nil {
			t.Fatalf("%+v", err)
		}
	}
}

func runOneStmt(opt plan.Optimizer, t *testing.T, sql string) error {
	t.Logf("SQL: %v\n", sql)
	stmts, err := mysql.Parse(opt.CurrentContext().GetContext(), sql, 1)
	if err != nil {
		t.Fatalf("%+v", err)
	}

	ctx := context.TODO()
	if stmt, ok := stmts[0].(*tree.ExplainStmt); ok {
		es := NewExplainDefaultOptions()
		for _, v := range stmt.Options {
			if strings.EqualFold(v.Name, "VERBOSE") {
				if strings.EqualFold(v.Value, "TRUE") || v.Value == "NULL" {
					es.Verbose = true
				} else if strings.EqualFold(v.Value, "FALSE") {
					es.Verbose = false
				} else {
					return moerr.NewInvalidInputf(ctx, "boolean value %v", v.Value)
				}
			} else if strings.EqualFold(v.Name, "ANALYZE") {
				if strings.EqualFold(v.Value, "TRUE") || v.Value == "NULL" {
					es.Analyze = true
				} else if strings.EqualFold(v.Value, "FALSE") {
					es.Analyze = false
				} else {
					return moerr.NewInvalidInputf(ctx, "boolean value %v", v.Value)
				}
			} else if strings.EqualFold(v.Name, "FORMAT") {
				if v.Name == "NULL" {
					return moerr.NewInvalidInputf(ctx, "parameter name %v", v.Name)
				} else if strings.EqualFold(v.Value, "TEXT") {
					es.Format = EXPLAIN_FORMAT_TEXT
				} else if strings.EqualFold(v.Value, "JSON") {
					es.Format = EXPLAIN_FORMAT_JSON
				} else {
					return moerr.NewInvalidInputf(ctx, "explain format %v", v.Value)
				}
			} else {
				return moerr.NewInvalidInputf(ctx, "EXPLAIN option %v", v.Name)
			}
		}

		// this sql always return one stmt
		ctx := opt.CurrentContext()
		logicPlan, err := plan.BuildPlan(ctx, stmt.Statement, false, nil)
		if err != nil {
			t.Errorf("Build Query Plan error: '%v'", tree.String(stmt, dialect.MYSQL))
			return err
		}
		buffer := NewExplainDataBuffer()
		explainQuery := NewExplainQueryImpl(logicPlan.GetQuery())
		err = explainQuery.ExplainPlan(ctx.GetContext(), buffer, es)
		if err != nil {
			t.Errorf("explain Query Plan error: '%v'", tree.String(stmt, dialect.MYSQL))
			return err
		}
		t.Log("\n" + buffer.ToString())
	}
	return nil
}

func TestCheckPlan(t *testing.T) {
	ctx := context.Background()

	t.Run("empty checkExpr should return nil", func(t *testing.T) {
		lines := []string{"line1", "line2", "line3"}
		err := checkPlan(ctx, lines, []string{})
		if err != nil {
			t.Errorf("Expected nil error for empty checkExpr, got: %v", err)
		}
	})

	t.Run("single pattern that exists", func(t *testing.T) {
		lines := []string{"line1", "line2 with pattern", "line3"}
		err := checkPlan(ctx, lines, []string{"pattern"})
		if err != nil {
			t.Errorf("Expected nil error when pattern exists, got: %v", err)
		}
	})

	t.Run("single pattern that doesn't exist", func(t *testing.T) {
		lines := []string{"line1", "line2", "line3"}
		err := checkPlan(ctx, lines, []string{"nonexistent"})
		if err == nil {
			t.Error("Expected error when pattern doesn't exist, got nil")
		}
		if !strings.Contains(err.Error(), "check expr nonexistent not found") {
			t.Errorf("Expected error message to contain 'check expr nonexistent not found', got: %v", err)
		}
	})

	t.Run("multiple patterns that exist in order", func(t *testing.T) {
		lines := []string{
			"line1 with first",
			"line2",
			"line3 with second",
			"line4",
			"line5 with third",
		}
		err := checkPlan(ctx, lines, []string{"first", "second", "third"})
		if err != nil {
			t.Errorf("Expected nil error when all patterns exist in order, got: %v", err)
		}
	})

	t.Run("multiple patterns where one doesn't exist", func(t *testing.T) {
		lines := []string{
			"line1 with first",
			"line2",
			"line3 with second",
			"line4",
		}
		err := checkPlan(ctx, lines, []string{"first", "second", "nonexistent"})
		if err == nil {
			t.Error("Expected error when pattern doesn't exist, got nil")
		}
		if !strings.Contains(err.Error(), "check expr nonexistent not found") {
			t.Errorf("Expected error message to contain 'check expr nonexistent not found', got: %v", err)
		}
	})

	t.Run("multiple patterns where second pattern appears before first", func(t *testing.T) {
		lines := []string{
			"line1 with second",
			"line2",
			"line3 with first",
		}
		err := checkPlan(ctx, lines, []string{"first", "second"})
		if err == nil {
			t.Error("Expected error when patterns are out of order, got nil")
		}
		// After finding "first", it should look for "second" in remaining lines
		// Since "second" was before "first", it won't be found
		if !strings.Contains(err.Error(), "check expr second not found") {
			t.Errorf("Expected error message to contain 'check expr second not found', got: %v", err)
		}
	})

	t.Run("regex pattern matching", func(t *testing.T) {
		lines := []string{
			"line1 with number 123",
			"line2",
			"line3 with word test",
		}
		err := checkPlan(ctx, lines, []string{`\d+`, "test"})
		if err != nil {
			t.Errorf("Expected nil error when regex patterns match, got: %v", err)
		}
	})

	t.Run("invalid regex pattern", func(t *testing.T) {
		lines := []string{"line1", "line2"}
		err := checkPlan(ctx, lines, []string{`[invalid`})
		if err == nil {
			t.Error("Expected error for invalid regex pattern, got nil")
		}
	})

	t.Run("pattern at beginning of lines", func(t *testing.T) {
		lines := []string{
			"first pattern here",
			"line2",
			"line3",
		}
		err := checkPlan(ctx, lines, []string{"first"})
		if err != nil {
			t.Errorf("Expected nil error when pattern is at beginning, got: %v", err)
		}
	})

	t.Run("pattern at end of lines", func(t *testing.T) {
		lines := []string{
			"line1",
			"line2",
			"last pattern here",
		}
		err := checkPlan(ctx, lines, []string{"last"})
		if err != nil {
			t.Errorf("Expected nil error when pattern is at end, got: %v", err)
		}
	})

	t.Run("case sensitive pattern matching", func(t *testing.T) {
		lines := []string{
			"line1 with Pattern",
			"line2",
		}
		err := checkPlan(ctx, lines, []string{"pattern"})
		if err == nil {
			t.Error("Expected error for case-sensitive mismatch, got nil")
		}
	})

	t.Run("multiple occurrences of same pattern", func(t *testing.T) {
		lines := []string{
			"line1 with pattern",
			"line2 with pattern",
			"line3 with pattern",
		}
		err := checkPlan(ctx, lines, []string{"pattern", "pattern"})
		if err != nil {
			t.Errorf("Expected nil error when pattern appears multiple times, got: %v", err)
		}
	})

	t.Run("empty lines with non-empty checkExpr", func(t *testing.T) {
		lines := []string{}
		err := checkPlan(ctx, lines, []string{"pattern"})
		if err == nil {
			t.Error("Expected error when lines are empty but checkExpr is not, got nil")
		}
	})
}

func TestAnalyzeInfoDescribeImpl_GetDescription_ReadSize(t *testing.T) {
	ctx := context.Background()
	options := &ExplainOptions{
		Format:   EXPLAIN_FORMAT_TEXT,
		Verbose:  false,
		Analyze:  true,
		NodeType: plan2.Node_TABLE_SCAN,
	}

	tests := []struct {
		name            string
		analyzeInfo     *plan2.AnalyzeInfo
		wantContains    []string
		wantNotContains []string
	}{
		{
			name: "with ReadSize, S3ReadSize, DiskReadSize",
			analyzeInfo: &plan2.AnalyzeInfo{
				TimeConsumed:     1000000000, // 1000ms
				WaitTimeConsumed: 0,
				InputRows:        1000,
				OutputRows:       500,
				InputSize:        16 * 1024 * 1024,  // 16MB
				OutputSize:       8 * 1024 * 1024,   // 8MB
				MemorySize:       4 * 1024 * 1024,   // 4MB
				MemoryMin:        2 * 1024 * 1024,   // 2MB
				MemoryMax:        6 * 1024 * 1024,   // 6MB
				ReadSize:         153 * 1024 * 1024, // 153MB
				S3ReadSize:       150 * 1024 * 1024, // 150MB
				DiskReadSize:     3 * 1024 * 1024,   // 3MB
				InputBlocks:      10,
			},
			wantContains: []string{
				"timeConsumed=1000ms",
				"inputRows=1000",
				"outputRows=500",
				"InputSize=",
				"OutputSize=",
				" ReadSize=", // Format: ReadSize=total|s3|disk
				"|",          // Check for pipe separator
				"inputBlocks=10",
				" MemorySize=",
			},
			wantNotContains: []string{
				" S3ReadSize=",
				" DiskReadSize=",
			},
		},
		{
			name: "with ReadSize only, no S3ReadSize and DiskReadSize",
			analyzeInfo: &plan2.AnalyzeInfo{
				TimeConsumed:     500000000, // 500ms
				WaitTimeConsumed: 0,
				InputRows:        500,
				OutputRows:       250,
				InputSize:        8 * 1024 * 1024,  // 8MB
				OutputSize:       4 * 1024 * 1024,  // 4MB
				MemorySize:       2 * 1024 * 1024,  // 2MB
				MemoryMin:        1 * 1024 * 1024,  // 1MB
				MemoryMax:        3 * 1024 * 1024,  // 3MB
				ReadSize:         10 * 1024 * 1024, // 10MB
				S3ReadSize:       0,
				DiskReadSize:     0,
				InputBlocks:      5,
			},
			wantContains: []string{
				" ReadSize=", // Format: ReadSize=total|s3|disk (always present)
				"|",          // Check for pipe separator
			},
			wantNotContains: []string{
				" S3ReadSize=",
				" DiskReadSize=",
			},
		},
		{
			name: "with S3ReadSize and DiskReadSize, no ReadSize",
			analyzeInfo: &plan2.AnalyzeInfo{
				TimeConsumed:     200000000, // 200ms
				WaitTimeConsumed: 0,
				InputRows:        200,
				OutputRows:       100,
				InputSize:        4 * 1024 * 1024, // 4MB
				OutputSize:       2 * 1024 * 1024, // 2MB
				MemorySize:       1 * 1024 * 1024, // 1MB
				MemoryMin:        512 * 1024,      // 512KB
				MemoryMax:        2 * 1024 * 1024, // 2MB
				ReadSize:         0,
				S3ReadSize:       50 * 1024 * 1024, // 50MB
				DiskReadSize:     5 * 1024 * 1024,  // 5MB
				InputBlocks:      3,
			},
			wantContains: []string{
				" ReadSize=", // Format: ReadSize=total|s3|disk (always present, even if total is 0)
				"|",          // Check for pipe separator
			},
			wantNotContains: []string{
				" S3ReadSize=",
				" DiskReadSize=",
			},
		},
		{
			name: "all ReadSize fields are zero",
			analyzeInfo: &plan2.AnalyzeInfo{
				TimeConsumed:     100000000, // 100ms
				WaitTimeConsumed: 0,
				InputRows:        100,
				OutputRows:       50,
				InputSize:        2 * 1024 * 1024, // 2MB
				OutputSize:       1 * 1024 * 1024, // 1MB
				MemorySize:       512 * 1024,      // 512KB
				MemoryMin:        256 * 1024,      // 256KB
				MemoryMax:        1 * 1024 * 1024, // 1MB
				ReadSize:         0,
				S3ReadSize:       0,
				DiskReadSize:     0,
				InputBlocks:      1,
			},
			wantContains: []string{
				"timeConsumed=100ms",
				"inputRows=100",
				"outputRows=50",
				" ReadSize=", // Format: ReadSize=total|s3|disk (always present, even if all are 0)
				"|",          // Check for pipe separator
			},
			wantNotContains: []string{
				" S3ReadSize=",
				" DiskReadSize=",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			impl := NewAnalyzeInfoDescribeImpl(tt.analyzeInfo)
			buf := bytes.NewBuffer(nil)
			err := impl.GetDescription(ctx, options, buf)
			if err != nil {
				t.Fatalf("GetDescription() error = %v", err)
			}

			result := buf.String()
			for _, want := range tt.wantContains {
				if !strings.Contains(result, want) {
					t.Errorf("GetDescription() result should contain %q, got: %s", want, result)
				}
			}
			for _, notWant := range tt.wantNotContains {
				if strings.Contains(result, notWant) {
					t.Errorf("GetDescription() result should not contain %q, got: %s", notWant, result)
				}
			}
		})
	}
}

func TestPositionFunctionExplain(t *testing.T) {
	ctx := context.Background()
	options := NewExplainDefaultOptions()

	literal := func(s string) *plan2.Expr {
		return &plan2.Expr{
			Typ: plan2.Type{Id: int32(types.T_varchar)},
			Expr: &plan2.Expr_Lit{Lit: &plan2.Literal{
				Value: &plan2.Literal_Sval{Sval: s},
			}},
		}
	}
	badExpr := func() *plan2.Expr {
		return &plan2.Expr{
			Typ: plan2.Type{Id: int32(types.T_varchar)},
			Expr: &plan2.Expr_F{F: &plan2.Function{
				Func: &plan2.ObjectRef{Obj: -1, ObjName: "bad"},
			}},
		}
	}
	positionExpr := func(args ...*plan2.Expr) *plan2.Expr {
		return &plan2.Expr{
			Typ: plan2.Type{Id: int32(types.T_int64)},
			Expr: &plan2.Expr_F{F: &plan2.Function{
				Func: &plan2.ObjectRef{
					Obj:     function.EncodeOverloadID(function.POSITION, 0),
					ObjName: "position",
				},
				Args: args,
			}},
		}
	}

	tests := []struct {
		name    string
		expr    *plan2.Expr
		want    string
		wantErr bool
	}{
		{
			name: "format position",
			expr: positionExpr(literal("y"), literal("xyz")),
			want: "position('y' in 'xyz')",
		},
		{
			name:    "first arg error",
			expr:    positionExpr(badExpr(), literal("xyz")),
			wantErr: true,
		},
		{
			name:    "second arg error",
			expr:    positionExpr(literal("y"), badExpr()),
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			buf := bytes.NewBuffer(nil)
			err := describeExpr(ctx, tt.expr, options, buf)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("expected error")
				}
				return
			}
			if err != nil {
				t.Fatalf("describeExpr() error = %v", err)
			}
			if got := buf.String(); got != tt.want {
				t.Fatalf("describeExpr() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestLikeWithEscapeExplain(t *testing.T) {
	ctx := context.Background()
	options := NewExplainDefaultOptions()
	literal := func(s string) *plan2.Expr {
		return &plan2.Expr{
			Typ: plan2.Type{Id: int32(types.T_varchar)},
			Expr: &plan2.Expr_Lit{Lit: &plan2.Literal{
				Value: &plan2.Literal_Sval{Sval: s},
			}},
		}
	}
	operator := func(name string) *plan2.Expr {
		registered, err := function.GetFunctionByName(ctx, name, []types.Type{
			types.T_varchar.ToType(),
			types.T_varchar.ToType(),
			types.T_varchar.ToType(),
		})
		if err != nil {
			t.Fatalf("resolve %s: %v", name, err)
		}
		return &plan2.Expr{
			Typ: plan2.Type{Id: int32(types.T_bool)},
			Expr: &plan2.Expr_F{F: &plan2.Function{
				Func: &plan2.ObjectRef{Obj: registered.GetEncodedOverloadID(), ObjName: name},
				Args: []*plan2.Expr{literal("a_b"), literal("a!_b"), literal("!")},
			}},
		}
	}
	not := func(arg *plan2.Expr) *plan2.Expr {
		registered, err := function.GetFunctionByName(ctx, "not", []types.Type{types.T_bool.ToType()})
		if err != nil {
			t.Fatalf("resolve not: %v", err)
		}
		return &plan2.Expr{
			Typ: plan2.Type{Id: int32(types.T_bool)},
			Expr: &plan2.Expr_F{F: &plan2.Function{
				Func: &plan2.ObjectRef{Obj: registered.GetEncodedOverloadID(), ObjName: "not"},
				Args: []*plan2.Expr{arg},
			}},
		}
	}

	tests := []struct {
		name string
		expr *plan2.Expr
		want string
	}{
		{name: "like", expr: operator("like"), want: "('a_b' like 'a!_b' ESCAPE '!')"},
		{name: "ilike", expr: operator("ilike"), want: "('a_b' ilike 'a!_b' ESCAPE '!')"},
		{name: "not like", expr: not(operator("like")), want: "(not ('a_b' like 'a!_b' ESCAPE '!'))"},
		{name: "not ilike", expr: not(operator("ilike")), want: "(not ('a_b' ilike 'a!_b' ESCAPE '!'))"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			buf := bytes.NewBuffer(nil)
			err := describeExpr(ctx, tt.expr, options, buf)
			if err != nil {
				t.Fatalf("describeExpr() error = %v", err)
			}
			if got := buf.String(); got != tt.want {
				t.Fatalf("describeExpr() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestExplainOrderedGroupConcat(t *testing.T) {
	ctx := context.Background()
	registered, err := function.GetFunctionByName(
		ctx,
		"group_concat",
		[]types.Type{types.T_varchar.ToType()},
	)
	if err != nil {
		t.Fatalf("resolve group_concat: %v", err)
	}
	ordinaryID := registered.GetEncodedOverloadID()
	for _, test := range []struct {
		name string
		id   int64
		want string
	}{
		{
			name: "ordinary",
			id:   ordinaryID,
			want: "group_concat(tw.v ORDER BY tw.k DESC NULLS FIRST SEPARATOR '~')",
		},
		{
			name: "distinct",
			id:   int64(uint64(ordinaryID) | function.Distinct),
			want: "group_concat(DISTINCT tw.v ORDER BY tw.k DESC NULLS FIRST SEPARATOR '~')",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			fn := &plan2.Function{
				Func: &plan2.ObjectRef{
					ObjName: "group_concat",
					Obj:     test.id,
				},
				Args: []*plan2.Expr{
					{
						Typ:  plan2.Type{Id: int32(types.T_varchar)},
						Expr: &plan2.Expr_Col{Col: &plan2.ColRef{Name: "tw.v"}},
					},
					{
						Typ:  plan2.Type{Id: int32(types.T_int64)},
						Expr: &plan2.Expr_Col{Col: &plan2.ColRef{Name: "tw.k"}},
					},
				},
				AggConfig: &plan2.AggregateConfig{Kind: &plan2.AggregateConfig_GroupConcat{
					GroupConcat: &plan2.GroupConcatConfig{
						Separator:      "~",
						ConcatArgCount: 1,
						Order: []*plan2.GroupConcatOrderKey{{
							ArgIndex: 1,
							Flag:     uint32(plan2.OrderBySpec_DESC | plan2.OrderBySpec_NULLS_FIRST),
						}},
					},
				}},
			}
			buf := bytes.NewBuffer(nil)
			err := explainOrderedGroupConcat(ctx, fn, &ExplainOptions{}, buf)
			if err != nil {
				t.Fatalf("explainOrderedGroupConcat() error = %v", err)
			}
			if got := buf.String(); got != test.want {
				t.Fatalf("explainOrderedGroupConcat() = %q, want %q", got, test.want)
			}
		})
	}

	t.Run("invalid config", func(t *testing.T) {
		err := explainOrderedGroupConcat(
			ctx,
			&plan2.Function{
				Func: &plan2.ObjectRef{ObjName: "group_concat", Obj: ordinaryID},
				AggConfig: &plan2.AggregateConfig{Kind: &plan2.AggregateConfig_GroupConcat{
					GroupConcat: &plan2.GroupConcatConfig{Separator: ","},
				}},
			},
			&ExplainOptions{},
			bytes.NewBuffer(nil),
		)
		if err == nil {
			t.Fatal("expected invalid ordered group_concat config")
		}
	})

	t.Run("order argument out of range", func(t *testing.T) {
		err := explainOrderedGroupConcat(
			ctx,
			&plan2.Function{
				Func: &plan2.ObjectRef{ObjName: "group_concat", Obj: ordinaryID},
				Args: []*plan2.Expr{plan.MakePlan2Float64ConstExprWithType(1)},
				AggConfig: &plan2.AggregateConfig{Kind: &plan2.AggregateConfig_GroupConcat{
					GroupConcat: &plan2.GroupConcatConfig{
						ConcatArgCount: 1,
						Order:          []*plan2.GroupConcatOrderKey{{ArgIndex: 1}},
					},
				}},
			},
			&ExplainOptions{},
			bytes.NewBuffer(nil),
		)
		if err == nil {
			t.Fatal("expected invalid ordered group_concat argument index")
		}
	})
}

func TestExplainOrderedPercentile(t *testing.T) {
	ctx := context.Background()
	value := &plan2.Expr{
		Typ:  plan2.Type{Id: int32(types.T_int64)},
		Expr: &plan2.Expr_Col{Col: &plan2.ColRef{Name: "tw.v"}},
	}
	percentile := plan.MakePlan2Float64ConstExprWithType(0.95)

	for _, tc := range []struct {
		name string
		fn   string
		desc byte
		want string
	}{
		{name: "ascending continuous", fn: "percentile_cont", want: "percentile_cont(0.95) WITHIN GROUP (ORDER BY tw.v ASC)"},
		{name: "descending discrete", fn: "percentile_disc", desc: 1, want: "percentile_disc(0.95) WITHIN GROUP (ORDER BY tw.v DESC)"},
		{name: "descending approximate", fn: "approx_percentile", desc: 1, want: "approx_percentile(0.95) WITHIN GROUP (ORDER BY tw.v DESC)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			registered, err := function.GetFunctionByName(ctx, tc.fn,
				[]types.Type{types.T_int64.ToType(), types.T_float64.ToType()})
			require.NoError(t, err)
			fn := &plan2.Function{
				Func: &plan2.ObjectRef{Obj: registered.GetEncodedOverloadID(), ObjName: tc.fn},
				Args: []*plan2.Expr{value},
				AggConfig: &plan2.AggregateConfig{Kind: &plan2.AggregateConfig_Percentile{
					Percentile: &plan2.PercentileConfig{Fraction: percentile, Descending: tc.desc == 1, WithinGroup: true},
				}},
			}
			buf := bytes.NewBuffer(nil)
			require.NoError(t, explainOrderedPercentile(ctx, fn, &ExplainOptions{}, buf))
			require.Equal(t, tc.want, buf.String())

			// Exercise the normal EXPLAIN dispatcher as well as the formatter
			// helper. Ordered percentiles are STANDARD_FUNCTIONs with a special
			// WITHIN GROUP rendering.
			expr := &plan2.Expr{
				Typ:  plan2.Type{Id: int32(types.T_float64)},
				Expr: &plan2.Expr_F{F: fn},
			}
			buf.Reset()
			require.NoError(t, describeExpr(ctx, expr, &ExplainOptions{}, buf))
			require.Equal(t, tc.want, buf.String())
		})
	}

	t.Run("ordinary approximate remains ordinary", func(t *testing.T) {
		registered, err := function.GetFunctionByName(ctx, "approx_percentile",
			[]types.Type{types.T_int64.ToType(), types.T_float64.ToType()})
		require.NoError(t, err)
		expr := &plan2.Expr{
			Typ: plan2.Type{Id: int32(types.T_float64)},
			Expr: &plan2.Expr_F{F: &plan2.Function{
				Func: &plan2.ObjectRef{
					Obj: registered.GetEncodedOverloadID(), ObjName: "approx_percentile",
				},
				Args: []*plan2.Expr{value, percentile},
			}},
		}
		buf := bytes.NewBuffer(nil)
		require.NoError(t, describeExpr(ctx, expr, &ExplainOptions{}, buf))
		require.Equal(t, "approx_percentile(tw.v, 0.95)", buf.String())
	})

	t.Run("invalid argument count", func(t *testing.T) {
		err := explainOrderedPercentile(ctx, &plan2.Function{
			Func: &plan2.ObjectRef{ObjName: "percentile_cont"},
			Args: []*plan2.Expr{value},
		}, &ExplainOptions{}, bytes.NewBuffer(nil))
		require.Error(t, err)
	})
}
