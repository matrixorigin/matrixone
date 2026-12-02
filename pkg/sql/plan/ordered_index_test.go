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

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestOrderedCoveringIndexTop(t *testing.T) {
	const idx = "idx_amount_created"
	ctx := newEncodedExistsPlanTestContext(t, 500)
	addCostActivityRegularIndex(t, ctx, idx, []string{"amount", "created_at", catalog.CreateAlias(catalog.CPrimaryKeyColName)}, false)
	opt := &encodedIndexPlanTestOptimizer{ctx: ctx}
	for _, tc := range []struct {
		sql string
		cap uint64
	}{
		{"select amount from cost_activity order by amount limit 10", 10},
		{"select created_at from cost_activity order by amount desc, created_at desc limit 5 offset 30", 35},
		{"select amount from cost_activity force index(idx_amount_created) where amount between 1 and 90 order by amount desc limit 10", 10},
		{"select amount from cost_activity ignore index for order by (idx_amount_created) order by amount limit 10", 0},
		{"select amount from cost_activity order by amount limit 500000", 0},
		{"select state from cost_activity order by amount limit 10", 0},
		{"select created_at from cost_activity order by amount, created_at desc limit 10", 0},
		{"select sql_calc_found_rows amount from cost_activity order by amount limit 1", 0},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			p, err := runOneStmt(opt, t, tc.sql)
			require.NoError(t, err)
			scan := findFirstIndexScanNode(p)
			if tc.cap == 0 {
				require.Empty(t, reachableIndexScanNames(p.GetQuery()))
				return
			}
			require.NotNil(t, scan)
			require.Equal(t, idx, scan.IndexScanInfo.IndexName)
			require.Equal(t, tc.cap, scan.GetIndexReaderParam().GetLimit().GetLit().GetU64Val())
			require.NotEmpty(t, scan.RecvMsgList)
			require.True(t, reachableNodeType(p.GetQuery(), pb.Node_SORT))
		})
	}
}

func TestOrderedCoveringIndexReadCost(t *testing.T) {
	ctx := newEncodedExistsPlanTestContext(t, 500)
	table := ctx.tables["cost_activity"]
	table.Cols[table.Name2ColIndex["state"]].Typ = pb.Type{Id: int32(types.T_varbinary), Width: 1600, NotNullable: true}
	pk := catalog.CreateAlias(table.Pkey.PkeyColName)
	addCostActivityRegularIndex(t, ctx, "idx_wide", []string{"amount", "state", pk}, true)
	addCostActivityRegularIndex(t, ctx, "idx_compact", []string{"amount", "created_at", pk}, false)
	opt := &encodedIndexPlanTestOptimizer{ctx: ctx}
	stats := ctx.statsByID[table.TblId]
	for _, tc := range []struct {
		rows, stateBytes uint64
		query, want      string
	}{
		{600000, 1024, "select amount from cost_activity order by amount limit 10", "idx_compact"},
		{600000, 1024, "select amount from cost_activity ignore index(idx_compact) order by amount limit 10", ""},
		{600000, 1024, "select amount from cost_activity force index(idx_wide) order by amount limit 10", "idx_wide"},
		{600000, 4, "select amount from cost_activity ignore index(idx_compact) order by amount limit 10", "idx_wide"},
		{600000, 0, "select amount from cost_activity ignore index(idx_compact) order by amount limit 10", ""},
		{6000, 1024, "select amount from cost_activity order by amount limit 3", ""},
		{6000, 1024, "select state from cost_activity order by amount limit 3", "idx_wide"},
	} {
		stats.TableCnt = float64(tc.rows)
		stats.BlockNumber = int64((tc.rows + objectio.BlockMaxRows - 1) / objectio.BlockMaxRows)
		stats.SizeMap["amount"], stats.SizeMap["created_at"] = 8*tc.rows, 8*tc.rows
		stats.SizeMap[table.Pkey.PkeyColName], stats.SizeMap["state"] = 14*tc.rows, tc.stateBytes*tc.rows
		p, err := runOneStmt(opt, t, tc.query)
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
	mock := NewMockOptimizer(true, newPlanTestProcess(t))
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
		require.Equal(t, tc.needsSort, reachableNodeType(p.GetQuery(), pb.Node_SORT), tc.query)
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
