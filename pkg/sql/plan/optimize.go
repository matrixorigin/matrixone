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
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/rule"
)

var defaultRules = []Rule{}
var prepareRules = []Rule{}

func init() {
	defaultRules = []Rule{
		rule.NewConstantFold(false),
	}
	prepareRules = []Rule{
		rule.NewConstantFold(true),
	}
}

func NewBaseOptimizer(ctx CompilerContext) *BaseOptimizer {
	return &BaseOptimizer{
		ctx:   ctx,
		rules: defaultRules,
	}
}

func NewPrepareOptimizer(ctx CompilerContext) *BaseOptimizer {
	return &BaseOptimizer{
		ctx:              ctx,
		rules:            prepareRules,
		skipLocalDomains: true,
	}
}

func (opt *BaseOptimizer) CurrentContext() CompilerContext {
	return opt.ctx
}

func (opt *BaseOptimizer) Optimize(stmt tree.Statement, isPrepareStmt bool, input *PlanningInput) (*Query, error) {
	return opt.OptimizeWithExecutionOwner(stmt, isPrepareStmt, input, nil)
}

// OptimizeWithExecutionOwner preserves the prepare route's genuinely
// executable SELECT identity through the optimizer's planning call; every
// other optimize entry stays ownership-neutral.
func (opt *BaseOptimizer) OptimizeWithExecutionOwner(stmt tree.Statement, isPrepareStmt bool, input *PlanningInput, execOwner *tree.Select) (*Query, error) {
	pn, err := BuildPlanWithExecutionOwner(opt.ctx, stmt, isPrepareStmt, input, execOwner)
	if err != nil {
		return nil, err
	}
	qry, ok := pn.Plan.(*plan.Plan_Query)
	if !ok {
		panic(moerr.NewInternalError(opt.ctx.GetContext(), pn.String()))
	}
	opt.qry = qry.Query
	skipLocalDomains := opt.skipLocalDomains
	opt.skipLocalDomains = skipLocalDomains || isPrepareStmt
	defer func() { opt.skipLocalDomains = skipLocalDomains }()
	q, err := opt.optimize()
	// Constant folding resolves the LIKE pattern. The final local domains
	// are derived after folding and node renumbering, before this projection.
	if _, direct := stmt.(*tree.Select); direct && err == nil && !opt.skipLocalDomains && q.StmtType == plan.Query_SELECT {
		pushdownProbePrefix(q)
	}
	return q, err
}

func (opt *BaseOptimizer) optimize() (*Query, error) {
	if len(opt.qry.Steps) == 0 {
		return opt.qry, nil
	}
	if opt.qry.Correlation != nil {
		if err := opt.qry.ValidateCorrelation(); err != nil {
			return nil, err
		}
		if err := plan.WalkQueryNodes(opt.qry, func(_ int32, n *plan.Node) error {
			for _, rule := range opt.rules {
				if rule.Match(n) {
					rule.Apply(n, opt.qry, opt.ctx.GetProcess())
				}
			}
			return nil
		}); err != nil {
			return nil, err
		}
		if err := compactCorrelationPlan(opt.qry); err != nil {
			return nil, err
		}
		return opt.qry, nil
	}
	for _, step := range opt.qry.Steps {
		opt.exploreNode(opt.qry.Nodes[step])
	}

	opt.pruneUsedNodes(opt.qry)
	if !opt.skipLocalDomains && opt.qry.StmtType == plan.Query_SELECT {
		opt.qry.LocalRuntimeFilterDomains = keepBuildRows(deriveFoldedLocalDomains(opt.qry, opt.ctx), opt.qry.LocalRuntimeFilterDomains)
	}

	return opt.qry, nil
}

func (opt *BaseOptimizer) exploreNode(n *Node) {
	for i := range n.Children {
		opt.exploreNode(opt.qry.Nodes[n.Children[i]])
	}
	for _, rule := range opt.rules {
		if rule.Match(n) {
			rule.Apply(n, opt.qry, opt.ctx.GetProcess())
		}
	}
}

func appendWindowValidationPrivilegeCarriers(oldNodes []*plan.Node, nodes *[]*plan.Node) {
	for _, node := range oldNodes {
		if !IsValidationPrivilegeCarrier(node) {
			continue
		}
		if id := node.NodeId; id >= 0 && int(id) < len(*nodes) && (*nodes)[id] == node {
			continue
		}
		node.NodeId = int32(len(*nodes))
		*nodes = append(*nodes, node)
	}
}

func (opt *BaseOptimizer) pruneUsedNodes(qry *plan.Query) {
	oldNodes := qry.Nodes
	newSteps := make([]int32, 0, len(qry.Steps))
	newNodes := make([]*plan.Node, 0, len(qry.Nodes))

	for _, step := range qry.Steps {
		newSteps = append(newSteps, opt.compactPlanTree(qry, step, &newNodes))
	}

	appendWindowValidationPrivilegeCarriers(oldNodes, &newNodes)
	qry.Steps = newSteps
	qry.Nodes = newNodes
	remapLocalRuntimeFilterDomains(qry, oldNodes)
}

func (opt *BaseOptimizer) compactPlanTree(qry *plan.Query, nodeID int32, nodes *[]*plan.Node) int32 {
	node := qry.Nodes[nodeID]

	for i, childID := range node.Children {
		node.Children[i] = opt.compactPlanTree(qry, childID, nodes)
	}

	node.NodeId = int32(len(*nodes))
	*nodes = append(*nodes, node)

	return node.NodeId
}
