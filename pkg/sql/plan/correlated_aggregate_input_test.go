// Copyright 2026 Matrix Origin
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
	"os"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

// sharedCorrelatedInput reports how many times lineitem is scanned and, when
// the plan computes one input in a producer step, how many columns it stores
// and how many readers it has.
func sharedCorrelatedInput(q *planpb.Query) (lineitemScans, stored, readers int) {
	for _, root := range q.Steps {
		seen := make(map[int32]bool)
		var walk func(int32)
		walk = func(id int32) {
			if seen[id] {
				return
			}
			seen[id] = true
			n := q.Nodes[id]
			switch {
			case n.NodeType == planpb.Node_TABLE_SCAN && n.TableDef.Name == "lineitem":
				lineitemScans++
			case n.NodeType == planpb.Node_SINK_SCAN && n.TableDef.Name == "correlated_input":
				readers++
			case n.NodeType == planpb.Node_SINK:
				stored = len(n.ProjectList)
			}
			for _, child := range n.Children {
				walk(child)
			}
		}
		walk(root)
	}
	return
}

func TestShareCorrelatedAggregateInput(t *testing.T) {
	const part = "p_brand = 'Brand#54' and p_container = 'LG BAG'"
	q17 := func(outer, inner string) string {
		return "select sum(l_extendedprice) / 7.0 from lineitem, part where p_partkey = l_partkey and " + part +
			outer + " and l_quantity < (select 0.2 * avg(l_quantity) from lineitem where l_partkey = p_partkey" + inner + ")"
	}
	// stored counts the columns the readers need. p_partkey equals l_partkey
	// in every stored row, but X stores both: the query may return either.
	shared := []struct {
		name, sql string
		stored    int
	}{
		{"q17", q17("", ""), 4},
		{"same input filter on both sides", q17(" and l_shipmode = 'AIR'", " and l_shipmode = 'AIR'"), 4},
		{"equalities written the other way", "select count(*) from lineitem, part where l_partkey = p_partkey and " + part +
			" and l_quantity < (select max(l_quantity) from lineitem where p_partkey = l_partkey)", 3},
		{"grouped outer query", "select p_size, sum(l_extendedprice) from lineitem, part where p_partkey = l_partkey and " +
			part + " and l_quantity > (select avg(l_quantity) from lineitem where l_partkey = p_partkey) group by p_size", 5},
		{"outer column in the subquery's result", "select sum(l_extendedprice) from lineitem, part where p_partkey = l_partkey and " +
			part + " and l_quantity < (select avg(l_quantity) * p_size / 10 from lineitem where l_partkey = p_partkey)", 5},
	}
	for _, tc := range shared {
		t.Run(tc.name, func(t *testing.T) {
			scans, stored, readers := sharedCorrelatedInput(tpchSF100PlanSQL(t, tc.sql))
			require.Equal(t, 1, scans)
			require.Equal(t, 2, readers)
			require.Equal(t, tc.stored, stored)
		})
	}

	// Each case breaks one premise; sharing would change the aggregate's
	// groups, so lineitem must still be read for each side.
	separate := []namedSQL{
		{"outer filters the input more", q17(" and l_shipmode = 'AIR'", "")},
		{"subquery filters the input more", q17("", " and l_shipmode = 'AIR'")},
		{"outer relation not unique on the key",
			"select count(*) from lineitem, partsupp where ps_partkey = l_partkey and ps_availqty < 10" +
				" and l_quantity < (select 0.2 * avg(l_quantity) from lineitem where l_partkey = ps_partkey)"},
		{"correlated to the input relation",
			"select count(*) from lineitem l1, part where p_partkey = l1.l_partkey and " + part +
				" and l1.l_quantity < (select avg(l2.l_quantity) from lineitem l2 where l2.l_partkey = l1.l_partkey)"},
		{"another predicate joins the two sides", q17(" and p_size > l_linenumber", "")},
		{"volatile predicate", q17(" and rand() >= 0", "")},
		{"no restriction on the outer relation", strings.Replace(q17("", ""), " and "+part, "", 1)},
	}
	for _, tc := range separate {
		t.Run(tc.name, func(t *testing.T) {
			scans, _, readers := sharedCorrelatedInput(tpchSF100PlanSQL(t, tc.sql))
			require.Equal(t, 2, scans)
			require.Zero(t, readers)
		})
	}
}

// Reading a shared result changes how the plan computes a column, not what the
// query returns: each result column keeps the table, origin and key flags it
// has when the plan reads the tables itself. In the first query p_partkey
// equals l_partkey in every shared row, but only p_partkey is part's key.
func TestSharedResultKeepsResultColumns(t *testing.T) {
	for _, tc := range []struct {
		name, sql string
		origins   []string
	}{
		{"correlated aggregate input", "select p_partkey, l_partkey, l_extendedprice, p_brand from lineitem, part" +
			" where p_partkey = l_partkey and p_brand = 'Brand#54' and p_container = 'LG BAG'" +
			" and l_quantity < (select 0.2 * avg(l_quantity) from lineitem where l_partkey = p_partkey)",
			[]string{"part", "lineitem", "lineitem", "part"}},
		{"reused CTE", "with x as (select l_orderkey, l_partkey, l_extendedprice from lineitem" +
			" where l_shipdate > date '1998-11-01')" +
			" select a.l_orderkey, a.l_partkey, b.l_extendedprice from x a join x b on a.l_orderkey = b.l_partkey",
			[]string{"lineitem", "lineitem", "lineitem"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			shared := tpchSF100PlanSQL(t, tc.sql)
			inPlace := tpchSF100PlanSQLWithHints(t, tc.sql, "sharedComputation=1")
			require.NotZero(t, sinkScans(shared))
			require.Zero(t, sinkScans(inPlace))

			got := resultColumnOrigins(shared)
			require.Equal(t, resultColumnOrigins(inPlace), got)
			origins := make([]string, len(got))
			for i, col := range got {
				origins[i] = col.table
			}
			require.Equal(t, tc.origins, origins)
		})
	}
}

type resultColumnOrigin struct {
	table, column            string
	primary, unique, notNull bool
	typ                      planpb.Type
}

// resultColumnOrigins is the metadata a result column takes from the column it
// reads. TblName is left out: a reused CTE names its columns by the alias.
func resultColumnOrigins(q *planpb.Query) []resultColumnOrigin {
	cols := GetResultColumnsFromPlan(&planpb.Plan{Plan: &planpb.Plan_Query{Query: q}})
	origins := make([]resultColumnOrigin, len(cols))
	for i, col := range cols {
		origins[i] = resultColumnOrigin{col.OriginTblName, col.OriginName, col.Primary, col.Unique, col.NotNull, col.Typ}
	}
	return origins
}

func sinkScans(q *planpb.Query) (n int) {
	for _, node := range q.Nodes {
		if node.NodeType == planpb.Node_SINK_SCAN {
			n++
		}
	}
	return
}

func TestCorrelatedAggregateDimensionCost(t *testing.T) {
	data, err := os.ReadFile("tpch/q2.sql")
	require.NoError(t, err)
	sql := string(data)
	t.Run("unknown inventory", func(t *testing.T) {
		setPlanTestCNs(t, 0)
		require.Zero(t, sinkScans(tpchSF100PlanSQL(t, sql)))
	})
	t.Run("multiple CNs", func(t *testing.T) {
		setPlanTestCNs(t, 2)
		require.Zero(t, sinkScans(tpchSF100PlanSQL(t, sql)))
	})
	setPlanTestCNs(t, 1)
	plan := tpchSF100PlanSQL(t, sql)
	disabled := tpchSF100PlanSQLWithHints(t, sql, "sharedComputation=1")
	require.Equal(t, 2, sinkScans(plan))
	require.Zero(t, sinkScans(disabled))
	require.Equal(t, resultColumnOrigins(disabled), resultColumnOrigins(plan))

	t.Run("skewed part keys", func(t *testing.T) {
		// Only two million of the twenty million part keys occur in partsupp.
		// NDV cannot tell whether the selected 1% of parts carry most rows.
		// The estimate admits two readers for 80M rows, but the same
		// selectivity on a much larger input must still respect the spill cap.
		query := strings.Replace(sql, "and p_type like '%TIN'", "", 1)
		require.NotEqual(t, sql, query)
		rows := tpchSF100Rows()
		ndv := map[string]float64{"ps_partkey": 2_000_000, "p_size": 100}
		readers := func(count float64) int {
			t.Helper()
			rows["partsupp"] = count
			ctx := newTPCHCompilerWithStats(t, "", rows, ndv)
			// The mock's 1 MiB memory limit would mask spill admission.
			ctx.GetProcess().Base.Lim.Size = 1 << 30
			stmt := mustParseStmt(t, ctx.GetContext(), query)
			defer stmt.Free()
			q, err := NewBaseOptimizer(ctx).Optimize(stmt, false, nil)
			require.NoError(t, err)
			return sinkScans(q)
		}
		require.Equal(t, 2, readers(80_000_000))
		require.Zero(t, readers(2_000_000_000))
	})

	t.Run("bound execution", func(t *testing.T) {
		// A projection-only parameter keeps the cost inputs unchanged. The
		// bound plan can outlive the current single-CN placement.
		ctx := newTPCHCompilerWithStats(t, "", tpchSF100Rows(), nil)
		query := strings.Replace(sql, "select", "select ? as marker,", 1)
		stmt := mustParseStmt(t, ctx.GetContext(), query)
		defer stmt.Free()

		proc := ctx.GetProcess()
		params := vector.NewVec(types.T_varchar.ToType(), proc.Mp())
		defer params.Free(proc.Mp())
		require.NoError(t, vector.AppendBytes(params, []byte("7"), false, proc.Mp()))
		proc.SetPrepareParams(params)
		defer proc.SetPrepareParams(nil)
		source := types.T_int64.ToType()
		bound, err := BuildPreparedExecutionPlan(ctx, stmt,
			[]PreparedSourceBinding{{Position: 0, Type: source}},
			[]any{ParamValue{Value: int64(7), SourceType: source, HasSourceType: true}})
		require.NoError(t, err)
		require.Zero(t, sinkScans(bound.Plan.GetQuery()))
	})

	// Keep the aggregate and outer restrictions identical in both cases.
	// Joining suppliers by nation instead of their primary key can multiply
	// each partsupp row. A missing equality can do the same.
	for _, tc := range []namedSQL{
		{"non-unique supplier key", "s_nationkey = ps_suppkey"},
		{"cartesian step", "s_suppkey > 0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			query := strings.ReplaceAll(sql, "s_suppkey = ps_suppkey", tc.sql)
			require.NotEqual(t, sql, query)
			require.Zero(t, sinkScans(tpchSF100PlanSQL(t, query)))
		})
	}
}
