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

package frontend

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/models"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestExplainProfileGeneration(t *testing.T) {
	stmt := tree.NewExplainAnalyze(nil, "text")
	defer stmt.Free()
	stmt.Options = []tree.OptionElem{{Name: "analyze", Value: "true"}, {Name: "verbose", Value: "true"}}
	ctx := &ExecCtx{reqCtx: t.Context(), stmt: stmt}
	q := &plan.Query{StmtType: plan.Query_SELECT, Steps: []int32{0}, Nodes: []*plan.Node{{Stats: &plan.Stats{Outcnt: 200000}, AnalyzeInfo: &plan.AnalyzeInfo{OutputRows: 479}}}}
	scan := &models.PhyOperator{OpName: vm.TableScan.String(), IsLast: true, OpStats: &process.OperatorStats{CallNum: 2, OutputRows: 479}}
	out := &models.PhyOperator{OpName: vm.Output.String(), NodeIdx: -1, OpStats: &process.OperatorStats{CallNum: 1, OutputRows: 5}, Children: []*models.PhyOperator{scan}}
	phy := &models.PhyPlan{LocalScope: []models.PhyScope{{RootOperator: out}}}

	require.False(t, ctx.captureExplainProfile(q, phy))
	require.Len(t, ctx.explainProfile.cardinality, 1)
	require.Contains(t, ctx.explainProfile.cardinality[0], "actualRows=479")
	ctx.beginStatementGeneration(nil)
	require.Nil(t, ctx.explainProfile)
	stmt.Options[1].Value = "false"
	require.False(t, ctx.captureExplainProfile(q, phy))
	require.Nil(t, ctx.explainProfile)

	stmt.Options[1].Value = "true"
	ctx.input = &UserInput{rewritePolicy: &rewritePolicySnapshot{roleRules: map[string]string{"policy": "enabled"}}}
	require.True(t, ctx.captureExplainProfile(q, phy))
	require.Empty(t, ctx.explainProfile.cardinality)
	require.Equal(t, "Result: outputRows=5", ctx.explainProfile.resultRowsLine)
	ctx.input = nil
	ctx.cw = &TxnComputationWrapper{preparedStmt: &PrepareStmt{rewritePolicyHasRoleRules: true}}
	require.True(t, ctx.captureExplainProfile(q, phy))
	require.Empty(t, ctx.explainProfile.cardinality)
	require.Equal(t, "Result: outputRows=5", ctx.explainProfile.resultRowsLine)
	ctx.Close()
	require.Nil(t, ctx.explainProfile)
}
