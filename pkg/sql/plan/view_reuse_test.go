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
	"testing"

	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

// viewReusePlanShape counts the lineitem scans, shared producers and their
// readers in the executable plan of sql.
func viewReusePlanShape(t *testing.T, sql string) (lineitemScans, sinks, sinkScans int) {
	t.Helper()
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	logicPlan, err := runOneStmt(mock, t, sql)
	require.NoError(t, err)
	query := logicPlan.GetQuery()
	require.NotNil(t, query)
	for nodeID := range cteReachablePlanNodes(query) {
		node := query.Nodes[nodeID]
		switch node.NodeType {
		case planpb.Node_TABLE_SCAN:
			if node.TableDef != nil && node.TableDef.Name == "lineitem" {
				lineitemScans++
			}
		case planpb.Node_SINK:
			sinks++
		case planpb.Node_SINK_SCAN:
			sinkScans++
		}
	}
	return
}

func TestViewReferencedTwiceSharesOneProducer(t *testing.T) {
	// TPC-H Q15 as the specification writes it, with CREATE VIEW.
	scans, sinks, sinkScans := viewReusePlanShape(t, `
		select s_suppkey, s_name, s_address, s_phone, total_revenue
		from supplier, revenue0
		where s_suppkey = supplier_no
		  and total_revenue = (select max(total_revenue) from revenue0)
		order by s_suppkey`)
	require.Equal(t, 1, scans)
	require.Equal(t, 1, sinks)
	require.Equal(t, 2, sinkScans)
}

func TestViewReuseKeepsDistinctExpansionsInline(t *testing.T) {
	for name, sql := range map[string]string{
		// two views with the same body are still two views
		"different views": `select a.supplier_no from revenue0 a join revenue1 b on a.supplier_no = b.supplier_no`,
		// a view referenced once has nothing to share
		"one reference": `select supplier_no from revenue0 where total_revenue > 0`,
		// each reference of a non-deterministic view must compute its own rows
		"non-deterministic": `select a.supplier_no from random_revenue a join random_revenue b on a.r = b.r`,
	} {
		t.Run(name, func(t *testing.T) {
			scans, sinks, sinkScans := viewReusePlanShape(t, sql)
			require.Equal(t, 0, sinks)
			require.Equal(t, 0, sinkScans)
			if name == "one reference" {
				require.Equal(t, 1, scans)
			} else {
				require.Equal(t, 2, scans)
			}
		})
	}
}
