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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/stretchr/testify/require"
)

func TestOrderedCoveringIndexTop(t *testing.T) {
	mock := NewMockOptimizer(true)
	addIndexHintChoiceTableForTest(mock)
	ctx := &backfillTopStatsContext{MockCompilerContext: &mock.ctxt, rows: 1000000}
	for _, tc := range []struct {
		sql string
		cap uint64
	}{
		{"select a from index_hint_t order by a limit 10", 10},
		{"select b from index_hint_t order by a desc,b desc limit 5 offset 30", 35},
		{"select a from index_hint_t force index(idx_a) where a between 1 and 90 order by a desc limit 10", 10},
		{"select a from index_hint_t ignore index for order by(idx_a,idx_ab,uk_ab) order by a limit 10", 0},
		{"select a from index_hint_t order by a limit 500000", 0},
		{"select a from index_hint_t order by b limit 10", 0},
		{"select b from index_hint_t order by a,b desc limit 10", 0},
		{"select sql_calc_found_rows a from index_hint_t order by a limit 1", 0},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			stmts, err := mysql.Parse(ctx.GetContext(), tc.sql, 1)
			require.NoError(t, err)
			p, err := BuildPlan(ctx, stmts[0], false)
			require.NoError(t, err)
			scan := findFirstIndexScanNode(p)
			if tc.cap == 0 {
				require.Empty(t, reachableIndexScanNames(p.GetQuery()))
				return
			}
			require.NotNil(t, scan)
			require.Equal(t, tc.cap, scan.GetIndexReaderParam().GetLimit().GetLit().GetU64Val())
			require.NotEmpty(t, scan.RecvMsgList)
			require.True(t, planHasSort(p))
		})
	}
}

func TestOrderedCoveringIndexReadCost(t *testing.T) {
	mock := NewMockOptimizer(true)
	addIndexHintChoiceTableForTest(mock)
	table := mock.ctxt.tables["index_hint_t"]
	// Both indexes have two physical parts. Put the wide unique key first.
	table.Indexes = []*pb.IndexDef{table.Indexes[2], table.Indexes[0]}
	table.Cols[1].Typ.NotNullable = true
	table.Cols[2].Typ = pb.Type{Id: int32(types.T_varbinary), Width: 4096, NotNullable: true}
	ctx := &backfillCachedStatsContext{
		backfillTopStatsContext: &backfillTopStatsContext{MockCompilerContext: &mock.ctxt},
		cache:                   NewStatsCache(),
	}
	for _, tc := range []struct {
		rows, bytesPerB uint64
		query, want     string
	}{
		{1000000, 1024, "select a from index_hint_t order by a limit 10", "idx_a"},
		{1000000, 1024, "select a from index_hint_t ignore index(idx_a) order by a limit 10", ""},
		{1000000, 1024, "select a from index_hint_t force index(uk_ab) order by a limit 10", "uk_ab"},
		{1000000, 4, "select a from index_hint_t ignore index(idx_a) order by a limit 10", "uk_ab"},
		{1000000, 0, "select a from index_hint_t ignore index(idx_a) order by a limit 10", ""},
		{6000, 1024, "select a from index_hint_t order by a limit 3", ""},
		{6000, 1024, "select b from index_hint_t order by a limit 3", "uk_ab"},
	} {
		ctx.rows = float64(tc.rows)
		stats := NewStatsInfo()
		stats.TableCnt = ctx.rows
		stats.SizeMap["b"] = tc.rows * tc.bytesPerB
		ctx.cache.Set(table.TblId, stats)
		stmts, err := mysql.Parse(ctx.GetContext(), tc.query, 1)
		require.NoError(t, err)
		p, err := BuildPlan(ctx, stmts[0], false)
		require.NoError(t, err)
		names := reachableIndexScanNames(p.GetQuery())
		if tc.want == "" {
			require.Empty(t, names, tc)
		} else {
			require.Equal(t, []string{tc.want}, names, tc)
		}
	}
}

func TestEqualityFixedScanOrder(t *testing.T) {
	mock := NewMockOptimizer(true)
	addIndexHintChoiceTableForTest(mock)
	for _, tc := range []struct {
		query     string
		needsSort bool
	}{
		{"select id from index_hint_t where a=3 order by a limit 2 offset 4", false},
		{"select a from index_hint_t where 3=a order by a", false},
		{"select id from index_hint_t where a=3 order by a,b limit 2", true},
		{"select a from index_hint_t where a in (3,4) order by a limit 2", true},
	} {
		p, err := runOneStmt(mock, t, tc.query)
		require.NoError(t, err)
		require.Equal(t, tc.needsSort, planHasSort(p), tc.query)
	}
}

func TestTopBoundsStayWithinTheirInput(t *testing.T) {
	for _, shared := range []bool{false, true} {
		builder, root := makeTestRegularIndexMessageBuilder(t, 2, 1, pb.OrderBySpec_DESC)
		scan := builder.qry.Nodes[0]
		if shared {
			// A second result uses the same scan without the first result's Top.
			builder.qry.Steps = []int32{root, scan.NodeId}
		} else {
			// An inner page must be selected before applying the outer order.
			scan.Limit = makePlan2Uint64ConstExprWithType(40)
		}
		builder.handleMessageFromTopToScan(root)
		require.Empty(t, scan.RecvMsgList)
		require.Nil(t, scan.IndexReaderParam)
	}
}
