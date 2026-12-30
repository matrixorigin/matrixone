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
	"slices"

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
		// rule.NewPredicatePushdown(),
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
		ctx:   ctx,
		rules: prepareRules,
	}
}

func (opt *BaseOptimizer) CurrentContext() CompilerContext {
	return opt.ctx
}

func (opt *BaseOptimizer) Optimize(stmt tree.Statement, isPrepareStmt bool) (*Query, error) {
	return opt.optimizePlan(BuildPlan(opt.ctx, stmt, isPrepareStmt))
}

// OptimizeExplainSelect runs the ordinary frontend EXPLAIN's optimizer.
// Its caller authorizes the result before applying EXPLAIN wrapper checks.
func (opt *BaseOptimizer) OptimizeExplainSelect(stmt *tree.Select, isPrepareStmt bool) (*Query, error) {
	return opt.optimizePlan(buildExplainSelect(opt.ctx, stmt, isPrepareStmt))
}

func (opt *BaseOptimizer) optimizePlan(pn *Plan, err error) (*Query, error) {
	if err != nil {
		return nil, err
	}
	qry, ok := pn.Plan.(*plan.Plan_Query)
	if !ok {
		panic(moerr.NewInternalError(opt.ctx.GetContext(), pn.String()))
	}
	opt.qry = qry.Query
	return opt.optimize()
}

func (opt *BaseOptimizer) optimize() (*Query, error) {
	if len(opt.qry.Steps) == 0 {
		return opt.qry, nil
	}
	for _, step := range opt.qry.Steps {
		opt.exploreNode(opt.qry.Nodes[step])
	}

	opt.pruneUsedNodes(opt.qry)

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

func (opt *BaseOptimizer) pruneUsedNodes(qry *plan.Query) {
	oldNodes := qry.Nodes
	newSteps := make([]int32, 0, len(qry.Steps))
	newNodes := make([]*plan.Node, 0, len(qry.Nodes))

	for _, step := range qry.Steps {
		newSteps = append(newSteps, opt.compactPlanTree(qry, step, &newNodes))
	}
	// Detached authorization carriers and catalog scans supply metadata for
	// privilege checks and plan invalidation without becoming execution steps.
	for _, node := range oldNodes {
		if node == nil {
			continue
		}
		if id := node.NodeId; id >= 0 && int(id) < len(newNodes) && newNodes[id] == node {
			continue
		}
		if !IsZeroScalarPrivilegeCarrier(node) {
			if len(qry.CatalogDependencies) == 0 || node.NodeType != plan.Node_TABLE_SCAN || node.ObjRef == nil || node.TableDef == nil {
				continue
			}
			ref := prepareSchemaRefWithSnapshot(node.ObjRef, node.TableDef, node.ScanSnapshot)
			if !slices.ContainsFunc(qry.CatalogDependencies, func(dep *plan.ObjectRef) bool {
				return samePrepareSchema(dep, ref)
			}) {
				continue
			}
		}
		node.NodeId = int32(len(newNodes))
		newNodes = append(newNodes, node)
	}

	qry.Steps = newSteps
	qry.Nodes = newNodes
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
