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

package explain

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"math"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	planpkg "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/util/json"
)

type sqlJSONPlan struct {
	QueryBlock sqlJSONQueryBlock `json:"query_block"`
	MatrixOne  sqlJSONMatrixOne  `json:"matrixone"`
}

type sqlJSONQueryBlock struct {
	SelectID   int                   `json:"select_id"`
	Table      *sqlJSONTable         `json:"table,omitempty"`
	NestedLoop []sqlJSONNestedLoopEl `json:"nested_loop,omitempty"`
}

type sqlJSONNestedLoopEl struct {
	Table *sqlJSONTable `json:"table"`
}

type sqlJSONTable struct {
	TableName         string   `json:"table_name"`
	AccessType        string   `json:"access_type,omitempty"`
	PossibleKeys      []string `json:"possible_keys,omitempty"`
	Key               string   `json:"key,omitempty"`
	AttachedCondition string   `json:"attached_condition,omitempty"`
}

type sqlJSONMatrixOne struct {
	SchemaVersion int           `json:"schema_version"`
	StatementType string        `json:"statement_type"`
	Steps         []sqlJSONStep `json:"steps"`
	Nodes         []sqlJSONNode `json:"nodes"`
	Edges         []sqlJSONEdge `json:"edges"`
}

type sqlJSONStep struct {
	Step int    `json:"step"`
	Root string `json:"root"`
}

type sqlJSONNode struct {
	ID           string              `json:"id"`
	Operator     string              `json:"operator"`
	Inputs       []string            `json:"inputs"`
	TableName    string              `json:"table_name,omitempty"`
	TableNames   []string            `json:"table_names,omitempty"`
	Projection   []string            `json:"projection,omitempty"`
	Filter       string              `json:"filter,omitempty"`
	Having       string              `json:"having,omitempty"`
	BlockFilter  string              `json:"block_filter,omitempty"`
	Limit        string              `json:"limit,omitempty"`
	Offset       string              `json:"offset,omitempty"`
	JoinType     string              `json:"join_type,omitempty"`
	Join         string              `json:"join_condition,omitempty"`
	GroupBy      string              `json:"group_by,omitempty"`
	Aggregate    string              `json:"aggregate,omitempty"`
	OrderBy      string              `json:"order_by,omitempty"`
	OrderBySpecs []sqlJSONOrderBy    `json:"order_by_specs,omitempty"`
	Windows      []sqlJSONWindow     `json:"windows,omitempty"`
	Assignments  []sqlJSONAssignment `json:"assignments,omitempty"`
	Expressions  []string            `json:"expressions,omitempty"`
	SourceSteps  []int32             `json:"source_steps,omitempty"`
	Statistics   map[string]float64  `json:"statistics,omitempty"`
}

type sqlJSONOrderBy struct {
	Expression string `json:"expression"`
	Direction  string `json:"direction"`
	Nulls      string `json:"nulls"`
	Collation  string `json:"collation,omitempty"`
	Unique     bool   `json:"unique,omitempty"`
}

type sqlJSONWindow struct {
	Function    string           `json:"function,omitempty"`
	PartitionBy []string         `json:"partition_by,omitempty"`
	OrderBy     []sqlJSONOrderBy `json:"order_by,omitempty"`
	Frame       *sqlJSONFrame    `json:"frame,omitempty"`
	Name        string           `json:"name,omitempty"`
}

type sqlJSONFrame struct {
	Unit  string `json:"unit"`
	Start string `json:"start,omitempty"`
	End   string `json:"end,omitempty"`
}

type sqlJSONAssignment struct {
	Target string `json:"target"`
	Value  string `json:"value"`
}

type sqlJSONEdge struct {
	From string `json:"from"`
	To   string `json:"to"`
}

type sqlJSONPlanBuilder struct {
	ctx        context.Context
	query      *plan.Query
	textOpts   ExplainOptions
	byID       map[int32]*plan.Node
	bindings   map[int32][]*plan.Node
	state      map[int32]uint8
	duplicates map[int32]struct{}
	nodes      []sqlJSONNode
	edges      []sqlJSONEdge
}

// BuildSQLJSONPlan serializes a query plan for the SQL EXPLAIN FORMAT=JSON
// interface. It intentionally uses a separate model from the internal
// diagnostic/UI JSON schema so the SQL contract can evolve independently.
func BuildSQLJSONPlan(ctx context.Context, query *plan.Query) ([]byte, error) {
	return buildSQLJSONPlan(ctx, query, nil)
}

func buildSQLJSONPlan(ctx context.Context, query *plan.Query, key *firstVisitKey) ([]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if query == nil {
		return nil, moerr.NewInvalidInput(ctx, "query plan is nil")
	}

	builder := &sqlJSONPlanBuilder{
		ctx:        ctx,
		query:      query,
		textOpts:   ExplainOptions{Format: EXPLAIN_FORMAT_TEXT, CompleteLiteralVectors: true, firstVisit: key},
		byID:       make(map[int32]*plan.Node, len(query.Nodes)),
		bindings:   make(map[int32][]*plan.Node),
		state:      make(map[int32]uint8, len(query.Nodes)),
		duplicates: make(map[int32]struct{}),
	}
	for _, node := range query.Nodes {
		if node == nil {
			continue
		}
		if _, exists := builder.byID[node.NodeId]; exists {
			builder.duplicates[node.NodeId] = struct{}{}
			continue
		}
		builder.byID[node.NodeId] = node
	}

	result := sqlJSONPlan{
		QueryBlock: sqlJSONQueryBlock{SelectID: 1},
		MatrixOne: sqlJSONMatrixOne{
			SchemaVersion: 1,
			StatementType: query.GetStmtType().String(),
			Steps:         make([]sqlJSONStep, 0, len(query.Steps)),
			Nodes:         make([]sqlJSONNode, 0, len(query.Nodes)),
			Edges:         make([]sqlJSONEdge, 0),
		},
	}
	for step, rootRef := range query.Steps {
		root := builder.resolveRoot(rootRef)
		if root == nil {
			return nil, moerr.NewInvalidInputf(ctx, "plan step %d references node %d", step, rootRef)
		}
		if err := builder.visit(root); err != nil {
			return nil, err
		}
		result.MatrixOne.Steps = append(result.MatrixOne.Steps, sqlJSONStep{
			Step: step,
			Root: strconv.FormatInt(int64(root.NodeId), 10),
		})
	}
	result.MatrixOne.Nodes = builder.nodes
	if builder.edges == nil {
		builder.edges = make([]sqlJSONEdge, 0)
	}
	result.MatrixOne.Edges = builder.edges
	if err := builder.populateQueryBlock(&result.QueryBlock); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	data, err := json.Marshal(result)
	if err != nil {
		return nil, moerr.NewInternalErrorf(ctx, "failed to serialize EXPLAIN FORMAT=JSON: %v", err)
	}
	return data, nil
}

func (b *sqlJSONPlanBuilder) resolveRoot(ref int32) *plan.Node {
	if ref < 0 || int(ref) >= len(b.query.Nodes) {
		return nil
	}
	return b.query.Nodes[ref]
}

func (b *sqlJSONPlanBuilder) resolveChild(ref int32) *plan.Node {
	if _, duplicate := b.duplicates[ref]; duplicate {
		return nil
	}
	return b.byID[ref]
}

func (b *sqlJSONPlanBuilder) visit(node *plan.Node) error {
	if node == nil {
		return nil
	}
	if _, duplicate := b.duplicates[node.NodeId]; duplicate {
		return moerr.NewInvalidInputf(b.ctx, "duplicate reachable plan node id %d", node.NodeId)
	}
	if err := b.ctx.Err(); err != nil {
		return err
	}
	switch b.state[node.NodeId] {
	case 1:
		return moerr.NewInvalidInputf(b.ctx, "cycle in plan at node %d", node.NodeId)
	case 2:
		return nil
	}
	b.state[node.NodeId] = 1

	item := sqlJSONNode{
		ID:          strconv.FormatInt(int64(node.NodeId), 10),
		Operator:    b.operator(node),
		Inputs:      make([]string, 0, len(node.Children)),
		Statistics:  finiteNodeStatistics(node),
		SourceSteps: append([]int32(nil), node.SourceStep...),
	}
	for _, tag := range node.BindingTags {
		b.bindings[tag] = append(b.bindings[tag], node)
	}
	nodeIndex := len(b.nodes)
	b.nodes = append(b.nodes, item)

	for _, childRef := range node.Children {
		if _, duplicate := b.duplicates[childRef]; duplicate {
			return moerr.NewInvalidInputf(b.ctx, "ambiguous child node id %d", childRef)
		}
		child := b.resolveChild(childRef)
		if child == nil {
			return moerr.NewInvalidInputf(b.ctx, "node %d references missing child %d", node.NodeId, childRef)
		}
		childID := strconv.FormatInt(int64(child.NodeId), 10)
		item.Inputs = append(item.Inputs, childID)
		b.edges = append(b.edges, sqlJSONEdge{From: childID, To: item.ID})
		if err := b.visit(child); err != nil {
			return err
		}
	}
	if err := b.addNodeDetails(&item, node); err != nil {
		return err
	}
	b.nodes[nodeIndex].Inputs = item.Inputs
	b.nodes[nodeIndex] = item
	b.state[node.NodeId] = 2
	return nil
}

func (b *sqlJSONPlanBuilder) operator(node *plan.Node) string {
	if node != nil && node.NodeType == plan.Node_TABLE_SCAN && node.IndexScanInfo.IsIndexScan {
		return IndexTableScan
	}
	name, err := NewMarshalNodeImpl(node).GetNodeName(b.ctx)
	if err == nil && name != "" {
		return name
	}
	if name := node.NodeType.String(); name != "" {
		return name
	}
	return "UNKNOWN"
}

func (b *sqlJSONPlanBuilder) addNodeDetails(item *sqlJSONNode, node *plan.Node) error {
	var err error
	if node.NodeType == plan.Node_AGG {
		item.Having, err = sqlJSONExprList(b.ctx, node.FilterList, &b.textOpts)
	} else {
		item.Filter, err = sqlJSONExprList(b.ctx, node.FilterList, &b.textOpts)
	}
	if err != nil {
		return err
	}
	item.BlockFilter, err = sqlJSONExprList(b.ctx, node.BlockFilterList, &b.textOpts)
	if err != nil {
		return err
	}
	item.Projection, err = sqlJSONExprValues(b.ctx, node.ProjectList, &b.textOpts)
	if err != nil {
		return err
	}
	item.Limit, err = sqlJSONExpr(b.ctx, node.Limit, &b.textOpts)
	if err != nil {
		return err
	}
	item.Offset, err = sqlJSONExpr(b.ctx, node.Offset, &b.textOpts)
	if err != nil {
		return err
	}
	item.OrderBySpecs, err = sqlJSONOrderByValues(b.ctx, node.OrderBy, &b.textOpts)
	if err != nil {
		return err
	}

	switch node.NodeType {
	case plan.Node_TABLE_SCAN, plan.Node_EXTERNAL_SCAN, plan.Node_MATERIAL_SCAN:
		item.TableName = sqlJSONTableName(node)
	case plan.Node_JOIN:
		item.JoinType = node.JoinType.String()
		item.Join, err = sqlJSONExprList(b.ctx, node.OnList, &b.textOpts)
		if err != nil {
			return err
		}
	case plan.Node_AGG:
		if key := b.textOpts.firstVisit; key != nil && key.minimum == node {
			item.Expressions = append(item.Expressions, "recursive_min_bypass=true")
		}
		item.GroupBy, err = sqlJSONExprList(b.ctx, node.GroupBy, &b.textOpts)
		if err != nil {
			return err
		}
		item.Aggregate, err = sqlJSONExprList(b.ctx, node.AggList, &b.textOpts)
		if err != nil {
			return err
		}
	case plan.Node_SORT:
		buf := bytes.NewBuffer(make([]byte, 0, 128))
		if err := NewOrderByDescribeImpl(node.OrderBy).GetDescription(b.ctx, &b.textOpts, buf); err == nil {
			item.OrderBy = strings.TrimSpace(buf.String())
		} else {
			return err
		}
		item.Expressions, err = sqlJSONExprValues(b.ctx, sqlJSONLimitExpressions(node), &b.textOpts)
		if err != nil {
			return err
		}
	case plan.Node_WINDOW:
		item.Windows, err = sqlJSONWindowValues(b.ctx, node.WinSpecList, &b.textOpts)
		if err != nil {
			return err
		}
		for _, expr := range node.WinSpecList {
			if expr == nil || expr.GetW() != nil {
				continue
			}
			value, exprErr := sqlJSONExpr(b.ctx, expr, &b.textOpts)
			if exprErr != nil {
				return exprErr
			}
			if value == "" {
				return moerr.NewInvalidInput(b.ctx, "window node has an empty non-window expression")
			}
			item.Expressions = append(item.Expressions, value)
		}
	case plan.Node_TIME_WINDOW:
		exprs := make([]*plan.Expr, 0, len(node.TimeWindowPartitionBy)+5)
		exprs = append(exprs, node.TimeWindowPartitionBy...)
		exprs = append(exprs, node.Interval, node.Sliding, node.Timestamp, node.WEnd,
			node.GapFillStart, node.GapFillEnd)
		item.Expressions, err = sqlJSONExprValues(b.ctx, exprs, &b.textOpts)
		if err != nil {
			return err
		}
	case plan.Node_FILL:
		item.Expressions, err = sqlJSONFillExpressions(b.ctx, node, &b.textOpts)
		if err != nil {
			return err
		}
	case plan.Node_RECURSIVE_CTE:
		mode := "ALL"
		if node.RecursiveUnionDistinct {
			mode = "DISTINCT"
		}
		item.Expressions = []string{"recursive_union_mode=" + mode}
		if len(node.RecursiveDedupKey) > 0 {
			item.Expressions = append(item.Expressions,
				"recursive_dedup_key="+strings.Join(recursiveDedupKeyColumns(node.RecursiveDedupKey), ", "))
		} else if key := b.textOpts.firstVisit; key != nil && key.node == node {
			item.Expressions = append(item.Expressions, "recursive_first_visit_key="+key.columns)
		}
	case plan.Node_SAMPLE:
		item.Expressions, err = sqlJSONSampleExpressions(b.ctx, node.SampleFunc)
		if err != nil {
			return err
		}
		item.GroupBy, err = sqlJSONExprList(b.ctx, node.GroupBy, &b.textOpts)
		if err != nil {
			return err
		}
		item.Aggregate, err = sqlJSONExprList(b.ctx, node.AggList, &b.textOpts)
		if err != nil {
			return err
		}
	case plan.Node_PARTITION:
		buf := bytes.NewBuffer(make([]byte, 0, 128))
		if err := NewOrderByDescribeImpl(node.OrderBy).GetDescription(b.ctx, &b.textOpts, buf); err != nil {
			return err
		}
		item.OrderBy = strings.TrimSpace(buf.String())
		item.Expressions, err = sqlJSONExprValues(b.ctx, sqlJSONLimitExpressions(node), &b.textOpts)
		if err != nil {
			return err
		}
	case plan.Node_PROJECT, plan.Node_VALUE_SCAN, plan.Node_UNION, plan.Node_UNION_ALL,
		plan.Node_INTERSECT, plan.Node_INTERSECT_ALL, plan.Node_MINUS, plan.Node_MINUS_ALL,
		plan.Node_FUNCTION_SCAN, plan.Node_EXTERNAL_FUNCTION:
		exprs := node.ProjectList
		if node.NodeType == plan.Node_FUNCTION_SCAN || node.NodeType == plan.Node_EXTERNAL_FUNCTION {
			if node.TableDef == nil || node.TableDef.TblFunc == nil || node.TableDef.TblFunc.Name == "" {
				return moerr.NewInvalidInput(b.ctx, "table function metadata is missing")
			}
			item.TableName = node.TableDef.TblFunc.Name
			exprs = node.TblFuncExprList
		}
		item.Expressions, err = sqlJSONExprValues(b.ctx, exprs, &b.textOpts)
		if err != nil {
			return err
		}
	case plan.Node_INDEX_SEARCH_SCAN:
		if node.IndexSearchScan == nil || node.IndexSearchScan.Index == nil || node.IndexSearchScan.Index.IndexName == "" {
			return moerr.NewInvalidInput(b.ctx, "index search scan metadata is missing")
		}
		item.TableName = sqlJSONTableName(node)
		item.Expressions, err = sqlJSONIndexSearchExpressions(b.ctx, node.IndexSearchScan, &b.textOpts)
		if err != nil {
			return err
		}
	case plan.Node_INSERT:
		if node.InsertCtx != nil {
			item.TableName = sqlJSONTargetName(node.InsertCtx.Ref, node.InsertCtx.TableDef)
		}
	case plan.Node_DELETE:
		if node.DeleteCtx != nil {
			item.TableName = sqlJSONTargetName(node.DeleteCtx.Ref, node.DeleteCtx.TableDef)
		}
	case plan.Node_PRE_INSERT:
		if node.PreInsertCtx != nil {
			item.TableName = sqlJSONTargetName(node.PreInsertCtx.Ref, node.PreInsertCtx.TableDef)
			var err error
			item.Expressions, err = sqlJSONExprValues(b.ctx,
				[]*plan.Expr{node.PreInsertCtx.CompPkeyExpr, node.PreInsertCtx.ClusterByExpr},
				&b.textOpts)
			if err != nil {
				return err
			}
		}
	case plan.Node_MULTI_UPDATE:
		for _, update := range node.UpdateCtxList {
			if update == nil {
				continue
			}
			if name := sqlJSONTargetName(update.ObjRef, update.TableDef); name != "" {
				item.TableNames = append(item.TableNames, name)
			}
			assignments, err := b.sqlJSONUpdateAssignments(node, update)
			if err != nil {
				return err
			}
			item.Assignments = append(item.Assignments, assignments...)
		}
	case plan.Node_POSTDML:
		if node.PostDmlCtx != nil {
			item.TableName = sqlJSONObjectRefName(node.PostDmlCtx.Ref)
		}
	}
	return nil
}

func sqlJSONLimitExpressions(node *plan.Node) []*plan.Expr {
	if node == nil {
		return nil
	}
	exprs := make([]*plan.Expr, 0, 2)
	if node.Limit != nil {
		exprs = append(exprs, node.Limit)
	}
	if node.Offset != nil {
		exprs = append(exprs, node.Offset)
	}
	return exprs
}

type sqlJSONTableAccess struct {
	baseScan     *plan.Node
	indexScans   []*plan.Node
	drivenByJoin bool
	joinKeyCols  map[string]struct{}
	joinIdxKey   bool
}

type sqlJSONQueryBlockCollector struct {
	builder       *sqlJSONPlanBuilder
	visited       map[int32]bool
	consumedSteps map[int32]bool
	hasUserJoin   bool
}

// hasPhysicalSetBoundary walks all step roots with one visited set. A flat
// table or nested_loop cannot express independent set-operation inputs,
// including the anchor and member steps of a recursive CTE. Inspect the graph
// before collecting accesses, since SINK_SCAN expands a shared source once per
// consumer to preserve self-joins.
func (b *sqlJSONPlanBuilder) hasPhysicalSetBoundary() bool {
	visited := make(map[int32]bool, len(b.nodes))
	var visit func(*plan.Node) bool
	visit = func(node *plan.Node) bool {
		if node == nil || visited[node.NodeId] {
			return false
		}
		visited[node.NodeId] = true
		switch node.NodeType {
		case plan.Node_UNION:
			// The marked index-merge subtree belongs to one logical table.
			// With three or more indexes it also contains internal UNION ALLs.
			return node.ExtraOptions != planpkg.RegularIndexMergeOption
		case plan.Node_UNION_ALL, plan.Node_INTERSECT, plan.Node_INTERSECT_ALL,
			plan.Node_MINUS, plan.Node_MINUS_ALL, plan.Node_RECURSIVE_CTE:
			return true
		}
		for _, childRef := range node.Children {
			if visit(b.resolveChild(childRef)) {
				return true
			}
		}
		return false
	}
	// SourceStep references of SINK_SCAN are already roots in query.Steps.
	for _, rootRef := range b.query.Steps {
		if visit(b.resolveRoot(rootRef)) {
			return true
		}
	}
	return false
}

func (b *sqlJSONPlanBuilder) populateQueryBlock(qb *sqlJSONQueryBlock) error {
	if qb == nil || len(b.query.Steps) == 0 || b.hasPhysicalSetBoundary() {
		return nil
	}
	collector := &sqlJSONQueryBlockCollector{
		builder:       b,
		visited:       make(map[int32]bool, len(b.nodes)),
		consumedSteps: make(map[int32]bool, len(b.query.Steps)),
	}
	var accesses []*sqlJSONTableAccess
	// Start from the final output step so SINK_SCAN joins preserve join order,
	// then include any remaining unconsumed steps.
	lastStep := len(b.query.Steps) - 1
	collector.consumedSteps[int32(lastStep)] = true
	if root := b.resolveRoot(b.query.Steps[lastStep]); root != nil {
		accesses = append(accesses, collector.collect(root)...)
	}
	for i := 0; i < lastStep; i++ {
		if collector.consumedSteps[int32(i)] {
			continue
		}
		if root := b.resolveRoot(b.query.Steps[i]); root != nil {
			accesses = append(accesses, collector.collect(root)...)
		}
	}

	tables := make([]*sqlJSONTable, 0, len(accesses))
	for _, access := range accesses {
		tbl, err := b.buildQueryBlockTable(access)
		if err != nil {
			return err
		}
		if tbl != nil {
			tables = append(tables, tbl)
		}
	}

	switch {
	case len(tables) == 1:
		qb.Table = tables[0]
	case len(tables) > 1 && collector.hasUserJoin:
		qb.NestedLoop = make([]sqlJSONNestedLoopEl, len(tables))
		for i, tbl := range tables {
			qb.NestedLoop[i] = sqlJSONNestedLoopEl{Table: tbl}
		}
	}
	return nil
}

func (c *sqlJSONQueryBlockCollector) collect(node *plan.Node) []*sqlJSONTableAccess {
	if node == nil || c.visited[node.NodeId] {
		return nil
	}
	c.visited[node.NodeId] = true

	switch node.NodeType {
	case plan.Node_TABLE_SCAN, plan.Node_EXTERNAL_SCAN, plan.Node_MATERIAL_SCAN:
		if node.IndexScanInfo.IsIndexScan {
			return []*sqlJSONTableAccess{{indexScans: []*plan.Node{node}}}
		}
		if isInternalHiddenIndexScan(node) {
			return nil
		}
		return []*sqlJSONTableAccess{{baseScan: node}}

	case plan.Node_SINK_SCAN:
		var accesses []*sqlJSONTableAccess
		for _, step := range node.SourceStep {
			if step < 0 || int(step) >= len(c.builder.query.Steps) {
				continue
			}
			if source := c.builder.resolveRoot(c.builder.query.Steps[step]); source != nil {
				c.consumedSteps[step] = true
				subCollector := &sqlJSONQueryBlockCollector{
					builder:       c.builder,
					visited:       maps.Clone(c.visited),
					consumedSteps: c.consumedSteps,
				}
				accesses = append(accesses, subCollector.collect(source)...)
				if subCollector.hasUserJoin {
					c.hasUserJoin = true
				}
			}
		}
		return accesses

	case plan.Node_JOIN:
		if len(node.Children) == 2 {
			leftChild := c.builder.resolveChild(node.Children[0])
			rightChild := c.builder.resolveChild(node.Children[1])
			left := c.collect(leftChild)
			right := c.collect(rightChild)
			if node.JoinType == plan.Node_INDEX {
				return mergeIndexBackLookup(left, right)
			}
			c.hasUserJoin = true
			c.recordJoinKeyConstraints(node.OnList, leftChild, rightChild, left, right)
			return append(left, right...)
		}
		if node.JoinType != plan.Node_INDEX {
			c.hasUserJoin = true
		}
		var accesses []*sqlJSONTableAccess
		for _, childRef := range node.Children {
			accesses = append(accesses, c.collect(c.builder.resolveChild(childRef))...)
		}
		return accesses

	default:
		var accesses []*sqlJSONTableAccess
		for _, childRef := range node.Children {
			accesses = append(accesses, c.collect(c.builder.resolveChild(childRef))...)
		}
		if node.NodeType == plan.Node_UNION && node.ExtraOptions == planpkg.RegularIndexMergeOption {
			merged := &sqlJSONTableAccess{}
			for _, access := range accesses {
				merged.indexScans = append(merged.indexScans, access.indexScans...)
			}
			return []*sqlJSONTableAccess{merged}
		}
		return accesses
	}
}

// mergeIndexBackLookup folds a MatrixOne Node_INDEX back-lookup join (base
// table scan + hidden index table scan) into a single logical table access so
// EXPLAIN FORMAT=JSON reports one user table and its logical index key.
func mergeIndexBackLookup(left, right []*sqlJSONTableAccess) []*sqlJSONTableAccess {
	mergeOneSide := func(bases, indexes []*sqlJSONTableAccess) ([]*sqlJSONTableAccess, bool) {
		if len(indexes) == 0 || len(bases) == 0 {
			return nil, false
		}
		allIndexOnly := true
		for _, idxAcc := range indexes {
			if idxAcc.baseScan != nil || len(idxAcc.indexScans) == 0 {
				allIndexOnly = false
				break
			}
		}
		if !allIndexOnly {
			return nil, false
		}
		matchedAny := false
		var leftovers []*sqlJSONTableAccess
		for _, idxAcc := range indexes {
			var target *sqlJSONTableAccess
			for _, baseAcc := range bases {
				if baseAcc.baseScan == nil {
					continue
				}
				matches := true
				for _, scan := range idxAcc.indexScans {
					if !indexScanBelongsToBaseScan(baseAcc.baseScan, scan) {
						matches = false
						break
					}
				}
				if matches {
					target = baseAcc
					if len(baseAcc.indexScans) == 0 {
						break
					}
				}
			}
			if target != nil {
				target.indexScans = append(target.indexScans, idxAcc.indexScans...)
				matchedAny = true
			} else {
				leftovers = append(leftovers, idxAcc)
			}
		}
		if !matchedAny {
			return nil, false
		}
		return append(bases, leftovers...), true
	}

	if merged, ok := mergeOneSide(left, right); ok {
		return merged
	}
	if merged, ok := mergeOneSide(right, left); ok {
		return merged
	}
	return append(left, right...)
}

func indexScanBelongsToBaseScan(base, idx *plan.Node) bool {
	if base == nil || idx == nil || !idx.IndexScanInfo.IsIndexScan {
		return false
	}
	if idx.ParentObjRef != nil && base.ObjRef != nil &&
		idx.ParentObjRef.Obj != 0 && base.ObjRef.Obj != 0 {
		if idx.ParentObjRef.Obj != base.ObjRef.Obj {
			return false
		}
	} else {
		baseName := sqlJSONUnqualifiedTableName(base)
		belong := idx.IndexScanInfo.BelongToTable
		if belong == "" && idx.ParentObjRef != nil {
			belong = idx.ParentObjRef.ObjName
		}
		if baseName == "" || belong == "" || !strings.EqualFold(baseName, belong) {
			return false
		}
	}
	if base.TableDef != nil && len(base.TableDef.Indexes) > 0 {
		for _, def := range base.TableDef.Indexes {
			if def == nil {
				continue
			}
			if idx.IndexScanInfo.IndexTableName != "" &&
				strings.EqualFold(def.IndexTableName, idx.IndexScanInfo.IndexTableName) {
				return true
			}
			if idx.IndexScanInfo.IndexName != "" &&
				strings.EqualFold(def.IndexName, idx.IndexScanInfo.IndexName) {
				return true
			}
		}
		return false
	}
	return true
}

func isInternalHiddenIndexScan(node *plan.Node) bool {
	if node == nil || node.IndexScanInfo.IsIndexScan {
		return false
	}
	if node.ObjRef != nil && strings.HasPrefix(node.ObjRef.ObjName, catalog.IndexTableNamePrefix) {
		return true
	}
	if node.TableDef != nil && strings.HasPrefix(node.TableDef.Name, catalog.IndexTableNamePrefix) {
		return true
	}
	return false
}

func (c *sqlJSONQueryBlockCollector) recordJoinKeyConstraints(
	onList []*plan.Expr,
	leftChild, rightChild *plan.Node,
	left, right []*sqlJSONTableAccess,
) {
	if len(onList) == 0 || len(right) == 0 {
		return
	}
	rightByScan := make(map[*plan.Node]*sqlJSONTableAccess, len(right)*2)
	leftTags := collectAccessTags(left)
	rightByTag := make(map[int32]*sqlJSONTableAccess, len(right)*2)
	for _, acc := range right {
		for _, scan := range append([]*plan.Node{acc.baseScan}, acc.indexScans...) {
			if scan == nil {
				continue
			}
			rightByScan[scan] = acc
			for _, tag := range scan.BindingTags {
				rightByTag[tag] = acc
			}
		}
	}

	markRightJoinKey := func(acc *sqlJSONTableAccess, leafScan *plan.Node, leafCol *plan.ColRef) {
		if acc == nil || leafScan == nil || leafCol == nil {
			return
		}
		acc.drivenByJoin = true
		if leafScan.IndexScanInfo.IsIndexScan {
			if isIndexKeyColExpr(leafScan, &plan.Expr{Expr: &plan.Expr_Col{Col: leafCol}}) {
				acc.joinIdxKey = true
			}
		}
		if leafScan == acc.baseScan {
			if colName := resolveScanColName(acc.baseScan, leafCol); colName != "" {
				if acc.joinKeyCols == nil {
					acc.joinKeyCols = make(map[string]struct{})
				}
				acc.joinKeyCols[strings.ToLower(colName)] = struct{}{}
			}
		}
	}

	var visit func(*plan.Expr)
	visit = func(expr *plan.Expr) {
		if expr == nil {
			return
		}
		fn := expr.GetF()
		if fn == nil || fn.Func == nil {
			return
		}
		name := strings.ToLower(fn.Func.ObjName)
		if name == "and" {
			for _, arg := range fn.Args {
				visit(arg)
			}
			return
		}
		if name != "=" || len(fn.Args) != 2 {
			return
		}
		c0, c1 := fn.Args[0].GetCol(), fn.Args[1].GetCol()
		if c0 == nil || c1 == nil {
			return
		}

		// Finalized BuildPlan plans remap JOIN.OnList operands to local child
		// indices (RelPos 0 = left child, RelPos 1 = right child) and ColPos =
		// child ProjectList slot. Trace the right child's output slot down to
		// its underlying scan column first so remapped plans work accurately.
		if rightChild != nil && ((c0.RelPos == 0 && c1.RelPos == 1) || (c0.RelPos == 1 && c1.RelPos == 0)) {
			rightRef := c1
			if c0.RelPos == 1 {
				rightRef = c0
			}
			if leafScan, leafCol := c.resolveJoinOutputCol(rightChild, rightRef.ColPos, make(map[int32]bool)); leafScan != nil {
				if acc, ok := rightByScan[leafScan]; ok {
					markRightJoinKey(acc, leafScan, leafCol)
					return
				}
			}
		}

		// Fallback for unremapped plans whose OnList still uses BindingTags.
		var rightCol *plan.ColRef
		var acc *sqlJSONTableAccess
		if candidate, ok := rightByTag[c0.RelPos]; ok && leftTags[c1.RelPos] {
			rightCol, acc = c0, candidate
		} else if candidate, ok := rightByTag[c1.RelPos]; ok && leftTags[c0.RelPos] {
			rightCol, acc = c1, candidate
		}
		if acc == nil || rightCol == nil {
			return
		}
		for _, scan := range acc.indexScans {
			if nodeHasTag(scan, rightCol.RelPos) {
				markRightJoinKey(acc, scan, rightCol)
			}
		}
		if acc.baseScan != nil && nodeHasTag(acc.baseScan, rightCol.RelPos) {
			markRightJoinKey(acc, acc.baseScan, rightCol)
		}
	}
	for _, expr := range onList {
		visit(expr)
	}
}

func (c *sqlJSONQueryBlockCollector) resolveJoinOutputCol(
	node *plan.Node,
	slot int32,
	visited map[int32]bool,
) (*plan.Node, *plan.ColRef) {
	if node == nil || slot < 0 || visited[node.NodeId] {
		return nil, nil
	}
	visited[node.NodeId] = true

	if len(node.ProjectList) == 0 {
		switch node.NodeType {
		case plan.Node_TABLE_SCAN, plan.Node_EXTERNAL_SCAN, plan.Node_MATERIAL_SCAN:
			return node, &plan.ColRef{ColPos: slot}
		case plan.Node_PROJECT, plan.Node_FILTER, plan.Node_SORT, plan.Node_SINK:
			if len(node.Children) == 1 {
				return c.resolveJoinOutputCol(c.builder.resolveChild(node.Children[0]), slot, visited)
			}
		case plan.Node_SINK_SCAN:
			if len(node.SourceStep) == 1 {
				step := node.SourceStep[0]
				if step >= 0 && int(step) < len(c.builder.query.Steps) {
					if source := c.builder.resolveRoot(c.builder.query.Steps[step]); source != nil {
						return c.resolveJoinOutputCol(source, slot, visited)
					}
				}
			}
		}
		return nil, nil
	}

	if int(slot) >= len(node.ProjectList) {
		return nil, nil
	}
	slotCol := node.ProjectList[slot].GetCol()
	if slotCol == nil {
		return nil, nil
	}

	switch node.NodeType {
	case plan.Node_TABLE_SCAN, plan.Node_EXTERNAL_SCAN, plan.Node_MATERIAL_SCAN:
		return node, slotCol
	case plan.Node_JOIN:
		if slotCol.RelPos >= 0 && int(slotCol.RelPos) < len(node.Children) {
			return c.resolveJoinOutputCol(c.builder.resolveChild(node.Children[slotCol.RelPos]), slotCol.ColPos, visited)
		}
	case plan.Node_PROJECT, plan.Node_FILTER, plan.Node_SORT, plan.Node_SINK:
		if len(node.Children) == 1 && slotCol.RelPos == 0 {
			return c.resolveJoinOutputCol(c.builder.resolveChild(node.Children[0]), slotCol.ColPos, visited)
		}
	case plan.Node_SINK_SCAN:
		if len(node.SourceStep) == 1 {
			step := node.SourceStep[0]
			if step >= 0 && int(step) < len(c.builder.query.Steps) {
				if source := c.builder.resolveRoot(c.builder.query.Steps[step]); source != nil {
					return c.resolveJoinOutputCol(source, slotCol.ColPos, visited)
				}
			}
		}
	}
	return nil, nil
}

func collectAccessTags(accesses []*sqlJSONTableAccess) map[int32]bool {
	tags := make(map[int32]bool, len(accesses)*2)
	for _, acc := range accesses {
		for _, scan := range append([]*plan.Node{acc.baseScan}, acc.indexScans...) {
			if scan == nil {
				continue
			}
			for _, tag := range scan.BindingTags {
				tags[tag] = true
			}
		}
	}
	return tags
}

func nodeHasTag(node *plan.Node, tag int32) bool {
	if node == nil {
		return false
	}
	for _, candidate := range node.BindingTags {
		if candidate == tag {
			return true
		}
	}
	return false
}

func (b *sqlJSONPlanBuilder) buildQueryBlockTable(access *sqlJSONTableAccess) (*sqlJSONTable, error) {
	if access == nil {
		return nil, nil
	}
	tableName := sqlJSONQueryBlockTableName(access)
	if tableName == "" {
		return nil, nil
	}
	tbl := &sqlJSONTable{TableName: tableName}

	var condExprs []*plan.Expr
	if access.baseScan != nil && len(access.baseScan.FilterList) > 0 {
		condExprs = access.baseScan.FilterList
	} else if len(access.indexScans) == 1 {
		condExprs = access.indexScans[0].FilterList
	} else if len(access.indexScans) > 1 && access.baseScan == nil {
		var branches []string
		for _, scan := range access.indexScans {
			if len(scan.FilterList) == 0 {
				branches = nil
				break
			}
			values, err := sqlJSONExprValues(b.ctx, scan.FilterList, &b.textOpts)
			if err != nil {
				return nil, err
			}
			branches = append(branches, "("+strings.Join(values, " AND ")+")")
		}
		tbl.AttachedCondition = strings.Join(branches, " OR ")
	}
	if len(condExprs) > 0 {
		filter, err := sqlJSONExprList(b.ctx, condExprs, &b.textOpts)
		if err != nil {
			return nil, err
		}
		tbl.AttachedCondition = filter
	}

	b.populateTableKeyMetadata(tbl, access)
	return tbl, nil
}

func sqlJSONQueryBlockTableName(access *sqlJSONTableAccess) string {
	if access == nil {
		return ""
	}
	if access.baseScan != nil {
		if alias := sqlJSONBoundTableAlias(access.baseScan); alias != "" {
			return alias
		}
		return sqlJSONUnqualifiedTableName(access.baseScan)
	}
	if len(access.indexScans) > 0 {
		scan := access.indexScans[0]
		if alias := sqlJSONBoundTableAlias(scan); alias != "" {
			return alias
		}
		if scan.IndexScanInfo.BelongToTable != "" {
			return scan.IndexScanInfo.BelongToTable
		}
		if scan.ParentObjRef != nil {
			return scan.ParentObjRef.ObjName
		}
	}
	return ""
}

func sqlJSONUnqualifiedTableName(node *plan.Node) string {
	if node == nil {
		return ""
	}
	if node.IndexScanInfo.IsIndexScan {
		if node.IndexScanInfo.BelongToTable != "" {
			return node.IndexScanInfo.BelongToTable
		}
		if node.ParentObjRef != nil && node.ParentObjRef.ObjName != "" {
			return node.ParentObjRef.ObjName
		}
	}
	if node.ObjRef != nil && node.ObjRef.ObjName != "" {
		return node.ObjRef.ObjName
	}
	if node.TableDef != nil && node.TableDef.Name != "" {
		return node.TableDef.Name
	}
	return ""
}

type sqlJSONPredicateKind uint8

const (
	predNone sqlJSONPredicateKind = iota
	predRange
	predEq
)

func mergePredicateKind(a, b sqlJSONPredicateKind) sqlJSONPredicateKind {
	if a == predEq || b == predEq {
		return predEq
	}
	if a == predRange || b == predRange {
		return predRange
	}
	return predNone
}

func (b *sqlJSONPlanBuilder) populateTableKeyMetadata(tbl *sqlJSONTable, access *sqlJSONTableAccess) {
	if tbl == nil || access == nil {
		return
	}

	basePreds := make(map[string]sqlJSONPredicateKind)
	if access.baseScan != nil {
		collectScanColumnPredicates(access.baseScan, access.baseScan.FilterList, basePreds)
		collectScanColumnPredicates(access.baseScan, access.baseScan.BlockFilterList, basePreds)
	}

	if len(access.indexScans) > 0 {
		var keys []string
		seen := make(map[string]bool)
		for _, scan := range access.indexScans {
			name := scan.IndexScanInfo.IndexName
			if name != "" && !seen[strings.ToLower(name)] {
				seen[strings.ToLower(name)] = true
				keys = append(keys, name)
			}
		}
		tbl.Key = strings.Join(keys, ",")
		if len(keys) > 1 {
			tbl.AccessType = "index_merge"
			// Each selected branch constrains its leading logical part,
			// even when the common predicates of the base OR are empty.
			for _, scan := range access.indexScans {
				parts := logicalIndexParts(scan.IndexScanInfo.Parts)
				if len(parts) > 0 {
					col := strings.ToLower(parts[0])
					basePreds[col] = mergePredicateKind(basePreds[col], predRange)
				}
			}
		} else {
			tbl.AccessType = classifyIndexScanAccessType(access, basePreds)
		}
		if tbl.AccessType == "index" {
			keys = nil
		}
		tbl.PossibleKeys = collectPossibleKeys(access.baseScan, basePreds, access.joinKeyCols, keys...)
		return
	}

	if access.baseScan != nil {
		pkAccess := classifyPrimaryKeyAccessType(access.baseScan, basePreds, access.joinKeyCols)
		if pkAccess != "" {
			tbl.Key = "PRIMARY"
			tbl.AccessType = pkAccess
		} else {
			tbl.AccessType = "ALL"
		}
		tbl.PossibleKeys = collectPossibleKeys(access.baseScan, basePreds, access.joinKeyCols, tbl.Key)
	}
}

func classifyIndexScanAccessType(access *sqlJSONTableAccess, basePreds map[string]sqlJSONPredicateKind) string {
	idxScan := access.indexScans[0]
	info := idxScan.IndexScanInfo
	isUnique := info.IsUnique

	// First inspect predicates directly on the index scan's key column (col 0).
	idxPred := predNone
	fullUniqueEq := false
	inspectIndexFilters := func(exprs []*plan.Expr) {
		for _, expr := range exprs {
			kind, fullEq := inspectIndexKeyExpr(idxScan, expr, info)
			idxPred = mergePredicateKind(idxPred, kind)
			if fullEq {
				fullUniqueEq = true
			}
		}
	}
	inspectIndexFilters(idxScan.FilterList)
	inspectIndexFilters(idxScan.BlockFilterList)

	if idxPred == predEq {
		if isUnique && fullUniqueEq {
			if access.drivenByJoin {
				return "eq_ref"
			}
			return "const"
		}
		return "ref"
	}
	if idxPred == predRange {
		return "range"
	}

	// Fallback: inspect base-table predicates against the index parts.
	userParts := logicalIndexParts(info.Parts)
	if len(userParts) > 0 {
		leading := basePreds[strings.ToLower(userParts[0])]
		if leading == predEq {
			if isUnique {
				allEq := true
				for _, part := range userParts {
					if basePreds[strings.ToLower(part)] != predEq {
						allEq = false
						break
					}
				}
				if allEq {
					if access.drivenByJoin {
						return "eq_ref"
					}
					return "const"
				}
			}
			return "ref"
		}
		if leading == predRange {
			return "range"
		}
	}

	if access.joinIdxKey {
		if isUnique {
			return "eq_ref"
		}
		return "ref"
	}
	if len(userParts) > 0 && len(access.joinKeyCols) > 0 {
		if _, ok := access.joinKeyCols[strings.ToLower(userParts[0])]; ok {
			if isUnique {
				allBound := true
				for _, part := range userParts {
					if _, bound := access.joinKeyCols[strings.ToLower(part)]; !bound {
						allBound = false
						break
					}
				}
				if allBound {
					return "eq_ref"
				}
			}
			return "ref"
		}
	}
	return "index"
}

func inspectIndexKeyExpr(idxScan *plan.Node, expr *plan.Expr, info plan.IndexScanInfo) (sqlJSONPredicateKind, bool) {
	if expr == nil {
		return predNone, false
	}
	fn := expr.GetF()
	if fn == nil || fn.Func == nil {
		return predNone, false
	}
	name := strings.ToLower(fn.Func.ObjName)
	switch name {
	case "and":
		kind := predNone
		fullEq := false
		for _, arg := range fn.Args {
			k, f := inspectIndexKeyExpr(idxScan, arg, info)
			kind = mergePredicateKind(kind, k)
			if f {
				fullEq = true
			}
		}
		return kind, fullEq
	case "or":
		if len(fn.Args) == 0 {
			return predNone, false
		}
		for _, arg := range fn.Args {
			k, _ := inspectIndexKeyExpr(idxScan, arg, info)
			if k == predNone {
				return predNone, false
			}
		}
		return predRange, false
	case "=":
		if len(fn.Args) == 2 &&
			((isIndexKeyColExpr(idxScan, fn.Args[0]) && function.IsRuntimeConstant(fn.Args[1])) ||
				(isIndexKeyColExpr(idxScan, fn.Args[1]) && function.IsRuntimeConstant(fn.Args[0]))) {
			return predEq, true
		}
	case "prefix_eq":
		if len(fn.Args) == 2 && isIndexKeyColExpr(idxScan, fn.Args[0]) && function.IsRuntimeConstant(fn.Args[1]) {
			// A one-part physical index stores the column directly. A
			// byte-string prefix can match multiple distinct unique keys.
			// Secondary indexes include the implicit PK in Parts, so
			// their tuple prefixes retain the encoded-key semantics.
			if len(info.Parts) <= 1 {
				return predRange, false
			}
			numKeyParts := len(logicalIndexParts(info.Parts))
			serial := fn.Args[1].GetF()
			fullEq := info.IsUnique && numKeyParts > 0 && serial != nil && serial.Func != nil &&
				(serial.Func.ObjName == "serial" || serial.Func.ObjName == "serial_full") &&
				len(serial.Args) >= numKeyParts
			return predEq, fullEq
		}
	case "in", "prefix_in":
		if len(fn.Args) == 2 && isIndexKeyColExpr(idxScan, fn.Args[0]) && function.IsRuntimeConstant(fn.Args[1]) {
			return predRange, false
		}
	case "between", "prefix_between":
		if len(fn.Args) == 3 && isIndexKeyColExpr(idxScan, fn.Args[0]) &&
			function.IsRuntimeConstant(fn.Args[1]) && function.IsRuntimeConstant(fn.Args[2]) {
			return predRange, false
		}
	case "in_range", "prefix_in_range":
		if len(fn.Args) >= 3 && isIndexKeyColExpr(idxScan, fn.Args[0]) && allRuntimeConstants(fn.Args[1:]) {
			return predRange, false
		}
	case "<", "<=", ">", ">=":
		if len(fn.Args) == 2 &&
			((isIndexKeyColExpr(idxScan, fn.Args[0]) && function.IsRuntimeConstant(fn.Args[1])) ||
				(isIndexKeyColExpr(idxScan, fn.Args[1]) && function.IsRuntimeConstant(fn.Args[0]))) {
			return predRange, false
		}
	}
	return predNone, false
}

func isIndexKeyColExpr(idxScan *plan.Node, expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	col := expr.GetCol()
	if col == nil {
		return false
	}
	if idxScan != nil && idxScan.TableDef != nil && len(idxScan.TableDef.Cols) > 0 {
		if col.ColPos >= 0 && int(col.ColPos) < len(idxScan.TableDef.Cols) && idxScan.TableDef.Cols[col.ColPos] != nil {
			return idxScan.TableDef.Cols[col.ColPos].Name == catalog.IndexTableIndexColName
		}
		return strings.HasSuffix(col.Name, catalog.IndexTableIndexColName)
	}
	if col.ColPos == 0 {
		return true
	}
	return strings.HasSuffix(col.Name, catalog.IndexTableIndexColName)
}

func logicalIndexParts(parts []string) []string {
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		if strings.HasPrefix(part, catalog.AliasPrefix) {
			continue
		}
		if part != "" {
			out = append(out, part)
		}
	}
	return out
}

func primaryKeyColumns(tableDef *plan.TableDef) ([]string, string) {
	if tableDef == nil || tableDef.Pkey == nil {
		return nil, ""
	}
	pkName := tableDef.Pkey.PkeyColName
	if pkName == "" || pkName == catalog.FakePrimaryKeyColName {
		return nil, ""
	}
	if len(tableDef.Pkey.Names) > 0 {
		cols := make([]string, 0, len(tableDef.Pkey.Names))
		for _, name := range tableDef.Pkey.Names {
			if name != "" && name != catalog.FakePrimaryKeyColName {
				cols = append(cols, name)
			}
		}
		if len(cols) > 0 {
			return cols, pkName
		}
	}
	return []string{pkName}, pkName
}

func classifyPrimaryKeyAccessType(
	scan *plan.Node,
	preds map[string]sqlJSONPredicateKind,
	joinKeyCols map[string]struct{},
) string {
	if scan == nil || scan.TableDef == nil {
		return ""
	}
	pkCols, pkColName := primaryKeyColumns(scan.TableDef)
	if len(pkCols) == 0 {
		return ""
	}
	if pkColName != "" && pkColName != pkCols[0] {
		if kind := preds[strings.ToLower(pkColName)]; kind != predNone {
			if kind == predEq {
				return "const"
			}
			return "range"
		}
	}
	leading := preds[strings.ToLower(pkCols[0])]
	if leading == predEq {
		allConstEq := true
		for _, col := range pkCols {
			if preds[strings.ToLower(col)] != predEq {
				allConstEq = false
				break
			}
		}
		if allConstEq {
			return "const"
		}
		allBound := true
		for _, col := range pkCols {
			lower := strings.ToLower(col)
			_, inJoin := joinKeyCols[lower]
			if preds[lower] != predEq && !inJoin {
				allBound = false
				break
			}
		}
		if allBound {
			return "eq_ref"
		}
		return "ref"
	}
	if leading == predRange {
		return "range"
	}
	if len(joinKeyCols) > 0 {
		if _, ok := joinKeyCols[strings.ToLower(pkCols[0])]; ok {
			allBound := true
			for _, col := range pkCols {
				lower := strings.ToLower(col)
				_, inJoin := joinKeyCols[lower]
				if !inJoin && preds[lower] != predEq {
					allBound = false
					break
				}
			}
			if allBound {
				return "eq_ref"
			}
			return "ref"
		}
	}
	return ""
}

func collectPossibleKeys(
	baseScan *plan.Node,
	preds map[string]sqlJSONPredicateKind,
	joinKeyCols map[string]struct{},
	chosenKeys ...string,
) []string {
	var keys []string
	seen := make(map[string]struct{})
	add := func(name string) {
		if name == "" {
			return
		}
		lower := strings.ToLower(name)
		if _, ok := seen[lower]; ok {
			return
		}
		seen[lower] = struct{}{}
		keys = append(keys, name)
	}

	colReferenced := func(col string) bool {
		if col == "" {
			return false
		}
		lower := strings.ToLower(col)
		if preds[lower] != predNone {
			return true
		}
		_, ok := joinKeyCols[lower]
		return ok
	}

	if baseScan != nil && baseScan.TableDef != nil {
		pkCols, pkColName := primaryKeyColumns(baseScan.TableDef)
		if len(pkCols) > 0 && (colReferenced(pkCols[0]) || (pkColName != "" && colReferenced(pkColName))) {
			add("PRIMARY")
		}
		for _, idx := range baseScan.TableDef.Indexes {
			if idx == nil || idx.IndexName == "" || !idx.TableExist {
				continue
			}
			parts := logicalIndexParts(idx.Parts)
			if len(parts) > 0 && colReferenced(parts[0]) {
				add(idx.IndexName)
			}
		}
	}

	for _, key := range chosenKeys {
		add(key)
	}
	return keys
}

func collectScanColumnPredicates(scan *plan.Node, exprs []*plan.Expr, out map[string]sqlJSONPredicateKind) {
	for _, expr := range exprs {
		collectExprColumnPredicates(scan, expr, out)
	}
}

func collectExprColumnPredicates(scan *plan.Node, expr *plan.Expr, out map[string]sqlJSONPredicateKind) {
	if expr == nil {
		return
	}
	fn := expr.GetF()
	if fn == nil || fn.Func == nil {
		return
	}
	name := strings.ToLower(fn.Func.ObjName)
	switch name {
	case "and":
		for _, arg := range fn.Args {
			collectExprColumnPredicates(scan, arg, out)
		}
	case "or":
		if len(fn.Args) == 0 {
			return
		}
		var common map[string]struct{}
		for i, arg := range fn.Args {
			branch := make(map[string]sqlJSONPredicateKind)
			collectExprColumnPredicates(scan, arg, branch)
			if i == 0 {
				common = make(map[string]struct{}, len(branch))
				for col := range branch {
					common[col] = struct{}{}
				}
			} else {
				for col := range common {
					if _, ok := branch[col]; !ok {
						delete(common, col)
					}
				}
			}
		}
		for col := range common {
			out[col] = mergePredicateKind(out[col], predRange)
		}
	case "=":
		if len(fn.Args) == 2 {
			if colName := singleSideScanCol(scan, fn.Args[0], fn.Args[1]); colName != "" {
				lower := strings.ToLower(colName)
				out[lower] = mergePredicateKind(out[lower], predEq)
			}
		}
	case "prefix_eq", "in", "prefix_in":
		if len(fn.Args) == 2 {
			if col := fn.Args[0].GetCol(); col != nil && function.IsRuntimeConstant(fn.Args[1]) {
				if colName := resolveScanColName(scan, col); colName != "" {
					lower := strings.ToLower(colName)
					out[lower] = mergePredicateKind(out[lower], predRange)
				}
			}
		}
	case "between", "prefix_between":
		if len(fn.Args) == 3 {
			if col := fn.Args[0].GetCol(); col != nil &&
				function.IsRuntimeConstant(fn.Args[1]) &&
				function.IsRuntimeConstant(fn.Args[2]) {
				if colName := resolveScanColName(scan, col); colName != "" {
					lower := strings.ToLower(colName)
					out[lower] = mergePredicateKind(out[lower], predRange)
				}
			}
		}
	case "in_range", "prefix_in_range":
		if len(fn.Args) >= 3 {
			if col := fn.Args[0].GetCol(); col != nil && allRuntimeConstants(fn.Args[1:]) {
				if colName := resolveScanColName(scan, col); colName != "" {
					lower := strings.ToLower(colName)
					out[lower] = mergePredicateKind(out[lower], predRange)
				}
			}
		}
	case "<", "<=", ">", ">=":
		if len(fn.Args) == 2 {
			if colName := singleSideScanCol(scan, fn.Args[0], fn.Args[1]); colName != "" {
				lower := strings.ToLower(colName)
				out[lower] = mergePredicateKind(out[lower], predRange)
			}
		}
	}
}

func singleSideScanCol(scan *plan.Node, a, b *plan.Expr) string {
	if col := a.GetCol(); col != nil && function.IsRuntimeConstant(b) {
		return resolveScanColName(scan, col)
	}
	if col := b.GetCol(); col != nil && function.IsRuntimeConstant(a) {
		return resolveScanColName(scan, col)
	}
	return ""
}

func allRuntimeConstants(exprs []*plan.Expr) bool {
	if len(exprs) == 0 {
		return false
	}
	for _, expr := range exprs {
		if !function.IsRuntimeConstant(expr) {
			return false
		}
	}
	return true
}

func resolveScanColName(scan *plan.Node, col *plan.ColRef) string {
	if col == nil {
		return ""
	}
	if scan != nil && scan.TableDef != nil && col.ColPos >= 0 && int(col.ColPos) < len(scan.TableDef.Cols) && scan.TableDef.Cols[col.ColPos] != nil {
		return scan.TableDef.Cols[col.ColPos].Name
	}
	name := strings.TrimSpace(col.Name)
	if dot := strings.LastIndexByte(name, '.'); dot >= 0 && dot+1 < len(name) {
		return name[dot+1:]
	}
	return name
}

func sqlJSONIsTableScan(node *plan.Node) bool {
	if node == nil {
		return false
	}
	switch node.NodeType {
	case plan.Node_TABLE_SCAN, plan.Node_EXTERNAL_SCAN, plan.Node_MATERIAL_SCAN:
		return true
	default:
		return false
	}
}

func finiteNodeStatistics(node *plan.Node) map[string]float64 {
	if node == nil || node.Stats == nil {
		return nil
	}
	stats := make(map[string]float64, 3)
	appendFinite := func(name string, value float64) {
		if !math.IsNaN(value) && !math.IsInf(value, 0) {
			stats[name] = value
		}
	}
	appendFinite("cost", node.Stats.Cost)
	appendFinite("estimated_rows", node.Stats.Outcnt)
	appendFinite("row_size", node.Stats.Rowsize)
	if len(stats) == 0 {
		return nil
	}
	return stats
}

func sqlJSONExprValues(ctx context.Context, exprs []*plan.Expr, options *ExplainOptions) ([]string, error) {
	values := make([]string, 0, len(exprs))
	for _, expr := range exprs {
		value, err := sqlJSONExpr(ctx, expr, options)
		if err != nil {
			return nil, err
		}
		if value != "" {
			values = append(values, value)
		}
	}
	return values, nil
}

func sqlJSONExprList(ctx context.Context, exprs []*plan.Expr, options *ExplainOptions) (string, error) {
	values, err := sqlJSONExprValues(ctx, exprs, options)
	if err != nil {
		return "", err
	}
	return strings.Join(values, ", "), nil
}

func sqlJSONFillExpressions(ctx context.Context, node *plan.Node, options *ExplainOptions) ([]string, error) {
	switch node.FillType {
	case plan.Node_NONE, plan.Node_PREV, plan.Node_NEXT, plan.Node_NULL, plan.Node_VALUE, plan.Node_LINEAR:
	default:
		return nil, moerr.NewInvalidInputf(ctx, "fill node has unknown mode %d", node.FillType)
	}
	values := make([]string, 0, 1+len(node.AggList)+len(node.FillVal))
	values = append(values, "fill_type="+node.FillType.String())
	for _, role := range []struct {
		name  string
		exprs []*plan.Expr
	}{
		{"fill_target", node.AggList}, {"fill_value", node.FillVal},
	} {
		for i, expr := range role.exprs {
			if expr == nil {
				return nil, moerr.NewInvalidInputf(ctx, "%s[%d] expression is missing", role.name, i)
			}
			value, err := sqlJSONExpr(ctx, expr, options)
			if err != nil {
				return nil, err
			}
			values = append(values, role.name+"["+strconv.Itoa(i)+"]="+value)
		}
	}
	return values, nil
}

func sqlJSONSampleExpressions(ctx context.Context, spec *plan.SampleFuncSpec) ([]string, error) {
	if spec == nil {
		return nil, moerr.NewInvalidInput(ctx, "sample node metadata is missing")
	}
	if spec.Rows != -1 {
		if spec.Rows < 0 {
			return nil, moerr.NewInvalidInputf(ctx, "sample node has invalid row count %d", spec.Rows)
		}
		return []string{
			"sample_rows=" + strconv.FormatInt(int64(spec.Rows), 10),
			"sample_using_row=" + strconv.FormatBool(spec.UsingRow),
		}, nil
	}
	if spec.Percent < 0 {
		return nil, moerr.NewInvalidInputf(ctx, "sample node has invalid percent %v", spec.Percent)
	}
	return []string{
		"sample_percent=" + strconv.FormatFloat(spec.Percent, 'f', -1, 64),
		"sample_using_row=" + strconv.FormatBool(spec.UsingRow),
	}, nil
}

func sqlJSONIndexSearchExpressions(ctx context.Context, spec *plan.IndexSearchScan, options *ExplainOptions) ([]string, error) {
	if spec == nil || spec.Index == nil {
		return nil, moerr.NewInvalidInput(ctx, "index search scan metadata is missing")
	}
	values := make([]string, 0, 16+len(spec.PreFilters)+len(spec.IncludedColumns))
	values = append(values, "index="+spec.Index.IndexName)
	if spec.DistanceFunction != "" {
		values = append(values, "metric="+spec.DistanceFunction)
	}
	direction := spec.Direction.String()
	switch spec.Direction {
	case plan.OrderBySpec_INTERNAL, plan.OrderBySpec_ASC, plan.OrderBySpec_DESC:
		// valid vector scan directions
	default:
		return nil, moerr.NewInvalidInputf(ctx, "index search scan has unknown direction %d", spec.Direction)
	}
	values = append(values,
		"direction="+direction,
		"post_filter_over_fetch="+strconv.FormatBool(spec.PostFilterOverFetch),
	)
	if len(spec.AlgoOptions) > 0 {
		values = append(values, fmt.Sprintf("algo_options=0x%X", spec.AlgoOptions))
	}
	settings, err := indexSearchScanSettings(spec, true)
	if err != nil {
		return nil, err
	}
	values = append(values, settings...)
	for i, column := range spec.IncludedColumns {
		values = append(values, "included_column["+strconv.Itoa(i)+"]="+column)
	}
	payloadName := "query_vector"
	if isFulltextIndexSearchScan(spec) {
		payloadName = "query_payload"
	}
	for _, field := range []struct {
		name string
		expr *plan.Expr
	}{
		{name: payloadName, expr: spec.QueryPayload},
		{name: "candidate_limit", expr: spec.CandidateLimit},
	} {
		value, err := sqlJSONExpr(ctx, field.expr, options)
		if err != nil {
			return nil, err
		}
		if value != "" {
			values = append(values, field.name+"="+value)
		}
	}
	if len(spec.AlgoExprNames) != len(spec.AlgoExprs) {
		return nil, moerr.NewInvalidInput(ctx, "index search scan algorithm expression names do not match expressions")
	}
	seen := make(map[string]struct{}, len(spec.AlgoExprNames))
	for i, name := range spec.AlgoExprNames {
		if strings.TrimSpace(name) == "" {
			return nil, moerr.NewInvalidInput(ctx, "index search scan algorithm expression name is empty")
		}
		if _, duplicate := seen[name]; duplicate {
			return nil, moerr.NewInvalidInputf(ctx, "duplicate index search scan algorithm expression %s", name)
		}
		seen[name] = struct{}{}
		value, err := sqlJSONExpr(ctx, spec.AlgoExprs[i], options)
		if err != nil {
			return nil, err
		}
		if value == "" {
			return nil, moerr.NewInvalidInputf(ctx, "index search scan algorithm expression %s is missing", name)
		}
		values = append(values, name+"="+value)
	}
	if spec.DistanceRange != nil {
		for _, bound := range []struct {
			name      string
			boundType plan.BoundType
			expr      *plan.Expr
		}{
			{name: "distance_lower_bound", boundType: spec.DistanceRange.LowerBoundType, expr: spec.DistanceRange.LowerBound},
			{name: "distance_upper_bound", boundType: spec.DistanceRange.UpperBoundType, expr: spec.DistanceRange.UpperBound},
		} {
			if bound.expr == nil && bound.boundType == plan.BoundType_UNBOUNDED {
				continue
			}
			if bound.expr == nil {
				return nil, moerr.NewInvalidInputf(ctx, "index search scan %s expression is missing", bound.name)
			}
			boundType := bound.boundType.String()
			switch bound.boundType {
			case plan.BoundType_UNBOUNDED, plan.BoundType_INCLUSIVE, plan.BoundType_EXCLUSIVE:
			default:
				return nil, moerr.NewInvalidInputf(ctx, "index search scan %s has unknown bound type %d", bound.name, bound.boundType)
			}
			value, err := sqlJSONExpr(ctx, bound.expr, options)
			if err != nil {
				return nil, err
			}
			if value == "" {
				return nil, moerr.NewInvalidInputf(ctx, "index search scan %s expression is empty", bound.name)
			}
			values = append(values, bound.name+"_type="+boundType, bound.name+"="+value)
		}
	}
	for i, expr := range spec.PreFilters {
		value, err := sqlJSONExpr(ctx, expr, options)
		if err != nil {
			return nil, err
		}
		if value != "" {
			values = append(values, "pre_filter["+strconv.Itoa(i)+"]="+value)
		}
	}
	return values, nil
}

func sqlJSONOrderByValues(ctx context.Context, specs []*plan.OrderBySpec, options *ExplainOptions) ([]sqlJSONOrderBy, error) {
	values := make([]sqlJSONOrderBy, 0, len(specs))
	const knownFlags = plan.OrderBySpec_ASC | plan.OrderBySpec_DESC |
		plan.OrderBySpec_NULLS_FIRST | plan.OrderBySpec_NULLS_LAST | plan.OrderBySpec_UNIQUE
	for i, spec := range specs {
		if spec == nil {
			return nil, moerr.NewInvalidInputf(ctx, "order by specification %d is nil", i)
		}
		flag := spec.Flag
		if flag&^knownFlags != 0 {
			return nil, moerr.NewInvalidInputf(ctx, "order by specification %d has unknown flags %d", i, flag)
		}
		if flag&plan.OrderBySpec_ASC != 0 && flag&plan.OrderBySpec_DESC != 0 {
			return nil, moerr.NewInvalidInputf(ctx, "order by specification %d has both ASC and DESC", i)
		}
		if flag&plan.OrderBySpec_NULLS_FIRST != 0 && flag&plan.OrderBySpec_NULLS_LAST != 0 {
			return nil, moerr.NewInvalidInputf(ctx, "order by specification %d has both NULLS FIRST and NULLS LAST", i)
		}
		expression, err := sqlJSONExpr(ctx, spec.Expr, options)
		if err != nil {
			return nil, err
		}
		if expression == "" {
			return nil, moerr.NewInvalidInputf(ctx, "order by specification %d has no expression", i)
		}
		direction := "DEFAULT"
		if flag&plan.OrderBySpec_ASC != 0 {
			direction = "ASC"
		} else if flag&plan.OrderBySpec_DESC != 0 {
			direction = "DESC"
		}
		nulls := "DEFAULT"
		if flag&plan.OrderBySpec_NULLS_FIRST != 0 {
			nulls = "FIRST"
		} else if flag&plan.OrderBySpec_NULLS_LAST != 0 {
			nulls = "LAST"
		}
		values = append(values, sqlJSONOrderBy{
			Expression: expression,
			Direction:  direction,
			Nulls:      nulls,
			Collation:  spec.Collation,
			Unique:     flag&plan.OrderBySpec_UNIQUE != 0,
		})
	}
	return values, nil
}

func sqlJSONWindowValues(ctx context.Context, exprs []*plan.Expr, options *ExplainOptions) ([]sqlJSONWindow, error) {
	values := make([]sqlJSONWindow, 0, len(exprs))
	for i, expr := range exprs {
		if expr == nil {
			continue
		}
		window := expr.GetW()
		if window == nil {
			continue
		}
		function, err := sqlJSONExpr(ctx, window.WindowFunc, options)
		if err != nil {
			return nil, err
		}
		partitionBy, err := sqlJSONExprValues(ctx, window.PartitionBy, options)
		if err != nil {
			return nil, err
		}
		orderBy, err := sqlJSONOrderByValues(ctx, window.OrderBy, options)
		if err != nil {
			return nil, err
		}
		frame, err := sqlJSONFrameValue(ctx, window.Frame, options)
		if err != nil {
			return nil, err
		}
		if function == "" && len(partitionBy) == 0 && len(orderBy) == 0 && frame == nil && window.Name == "" {
			return nil, moerr.NewInvalidInputf(ctx, "window specification %d has no serializable fields", i)
		}
		values = append(values, sqlJSONWindow{
			Function:    function,
			PartitionBy: partitionBy,
			OrderBy:     orderBy,
			Frame:       frame,
			Name:        window.Name,
		})
	}
	return values, nil
}

func sqlJSONFrameValue(ctx context.Context, frame *plan.FrameClause, options *ExplainOptions) (*sqlJSONFrame, error) {
	if frame == nil {
		return nil, nil
	}
	var unit string
	switch frame.Type {
	case plan.FrameClause_ROWS:
		unit = "ROWS"
	case plan.FrameClause_RANGE:
		unit = "RANGE"
	default:
		return nil, moerr.NewInvalidInputf(ctx, "unknown window frame type %d", frame.Type)
	}
	start, err := sqlJSONFrameBound(ctx, frame.Start, options)
	if err != nil {
		return nil, err
	}
	end, err := sqlJSONFrameBound(ctx, frame.End, options)
	if err != nil {
		return nil, err
	}
	return &sqlJSONFrame{Unit: unit, Start: start, End: end}, nil
}

func sqlJSONFrameBound(ctx context.Context, bound *plan.FrameBound, options *ExplainOptions) (string, error) {
	if bound == nil {
		return "", nil
	}
	var direction string
	switch bound.Type {
	case plan.FrameBound_PRECEDING:
		direction = "PRECEDING"
	case plan.FrameBound_FOLLOWING:
		direction = "FOLLOWING"
	case plan.FrameBound_CURRENT_ROW:
		if bound.UnBounded || bound.Val != nil {
			return "", moerr.NewInvalidInput(ctx, "CURRENT ROW frame bound has a value")
		}
		return "CURRENT ROW", nil
	default:
		return "", moerr.NewInvalidInputf(ctx, "unknown window frame bound type %d", bound.Type)
	}
	if bound.UnBounded {
		return "UNBOUNDED " + direction, nil
	}
	value, err := sqlJSONExpr(ctx, bound.Val, options)
	if err != nil {
		return "", err
	}
	if value == "" {
		return "", moerr.NewInvalidInput(ctx, "bounded window frame is missing its value")
	}
	return value + " " + direction, nil
}

func (b *sqlJSONPlanBuilder) sqlJSONUpdateAssignments(node *plan.Node, update *plan.UpdateCtx) ([]sqlJSONAssignment, error) {
	if update == nil || update.TableDef == nil || len(update.InsertCols) == 0 {
		return nil, nil
	}
	target := sqlJSONTargetName(update.ObjRef, update.TableDef)
	assignments := make([]sqlJSONAssignment, 0, len(update.InsertCols))
	insertPos := 0
	for _, col := range update.TableDef.Cols {
		if col == nil || col.Name == catalog.Row_ID {
			continue
		}
		if insertPos >= len(update.InsertCols) {
			return nil, moerr.NewInvalidInputf(b.ctx, "update target %s is missing row-image expression for column %s", target, col.Name)
		}
		expr, ok := b.resolveUpdateColumnExpr(node, &update.InsertCols[insertPos])
		insertPos++
		if !ok || expr == nil {
			return nil, moerr.NewInvalidInputf(b.ctx, "update target %s cannot resolve row-image expression for column %s", target, col.Name)
		}
		value, err := sqlJSONExpr(b.ctx, expr, &b.textOpts)
		if err != nil {
			return nil, err
		}
		if value == "" {
			return nil, moerr.NewInvalidInputf(b.ctx, "update target %s has empty row-image expression for column %s", target, col.Name)
		}
		assignmentTarget := col.Name
		if target != "" {
			assignmentTarget = target + "." + col.Name
		}
		assignments = append(assignments, sqlJSONAssignment{Target: assignmentTarget, Value: value})
	}
	return assignments, nil
}

// resolveUpdateColumnExpr follows row-image references through passthrough
// projections in the context of each producer. A display name can terminate
// expansion unless the producer still supplies lineage, as with a UNION output.
func (b *sqlJSONPlanBuilder) resolveUpdateColumnExpr(node *plan.Node, ref *plan.ColRef) (*plan.Expr, bool) {
	active := make(map[sqlJSONUpdateExprKey]bool)
	return b.resolveUpdateRef(node, ref, active)
}

type sqlJSONUpdateExprKey struct {
	node *plan.Node
	expr *plan.Expr
}

func (b *sqlJSONPlanBuilder) resolveUpdateRef(node *plan.Node, ref *plan.ColRef, active map[sqlJSONUpdateExprKey]bool) (*plan.Expr, bool) {
	if ref == nil || ref.ColPos < 0 {
		return nil, false
	}
	if node != nil {
		switch node.NodeType {
		case plan.Node_JOIN:
			if node.JoinType == plan.Node_MARK && ref.RelPos == -1 {
				if ref.ColPos != 0 || len(node.Children) != 2 ||
					b.resolveChild(node.Children[0]) == nil || b.resolveChild(node.Children[1]) == nil {
					return nil, false
				}
				predicates, ok := b.resolveUpdateExprList(node, node.OnList, active)
				if !ok {
					return nil, false
				}
				conditions := make([]string, len(predicates))
				for i, predicate := range predicates {
					value, err := sqlJSONExpr(b.ctx, predicate, &b.textOpts)
					if err != nil {
						return nil, false
					}
					conditions[i] = value
				}
				condition := "TRUE"
				if len(conditions) > 0 {
					condition = strings.Join(conditions, " AND ")
				}
				// This is the generated three-valued marker over the right input,
				// not a scalar predicate or EXISTS. Keep outer IS TRUE/NOT wrappers.
				return &plan.Expr{Expr: &plan.Expr_Col{Col: &plan.ColRef{
					Name: "MARK[on: " + condition + "]",
				}}}, true
			}
		case plan.Node_SINK_SCAN:
			// Scan projections address the output of a source step, not a child.
			if ref.RelPos == 0 {
				if b.query == nil || len(node.SourceStep) != 1 {
					return nil, false
				}
				step := node.SourceStep[0]
				if step < 0 || int(step) >= len(b.query.Steps) {
					return nil, false
				}
				source := b.resolveRoot(b.query.Steps[step])
				if source == nil || source.NodeType != plan.Node_SINK || int(ref.ColPos) >= len(source.ProjectList) {
					return nil, false
				}
				return b.resolveUpdateExpr(source, source.ProjectList[ref.ColPos], active)
			}
		case plan.Node_AGG:
			// Aggregate output slots concatenate grouping and aggregate expressions.
			// Positional DML aggregates can use -2 for grouping slots as well.
			if ref.RelPos == -1 || ref.RelPos == -2 {
				pos := int(ref.ColPos)
				if pos < len(node.GroupBy) {
					return b.resolveUpdateExpr(node, node.GroupBy[pos], active)
				}
				pos -= len(node.GroupBy)
				if pos >= len(node.AggList) {
					return nil, false
				}
				return b.resolveUpdateExpr(node, node.AggList[pos], active)
			}
		case plan.Node_WINDOW:
			if ref.RelPos == -1 {
				if len(node.Children) != 1 {
					return nil, false
				}
				child := b.resolveChild(node.Children[0])
				if child == nil {
					return nil, false
				}
				pos := int(ref.ColPos) - len(child.ProjectList)
				if pos < 0 || pos >= len(node.WinSpecList) {
					return nil, false
				}
				return b.resolveUpdateExpr(node, node.WinSpecList[pos], active)
			}
		case plan.Node_UNION, plan.Node_UNION_ALL:
			if ref.RelPos == 0 {
				if len(node.Children) != 2 {
					return nil, false
				}
				branches := make([]string, len(node.Children))
				for i, childID := range node.Children {
					child := b.resolveChild(childID)
					if child == nil || int(ref.ColPos) >= len(child.ProjectList) {
						return nil, false
					}
					expr, ok := b.resolveUpdateExpr(child, child.ProjectList[ref.ColPos], active)
					if !ok {
						return nil, false
					}
					value, err := sqlJSONExpr(b.ctx, expr, &b.textOpts)
					if err != nil {
						return nil, false
					}
					branches[i] = "branch " + strconv.Itoa(i+1) + ": " + value
				}
				// A set output can come from either input. This named expression is
				// display-only lineage, never substituted into the execution plan.
				return &plan.Expr{Expr: &plan.Expr_Col{Col: &plan.ColRef{
					Name: node.NodeType.String() + "[" + strings.Join(branches, "; ") + "]",
				}}}, true
			}
		}
	}
	if node != nil && ref.RelPos >= 0 && int(ref.RelPos) < len(node.Children) {
		child := b.resolveChild(node.Children[ref.RelPos])
		if child == nil || int(ref.ColPos) >= len(child.ProjectList) {
			return nil, false
		}
		return b.resolveUpdateExpr(child, child.ProjectList[ref.ColPos], active)
	}
	// Unpruned plans retain logical binding tags instead of local input indexes.
	for _, producer := range b.bindings[ref.RelPos] {
		if int(ref.ColPos) < len(producer.ProjectList) {
			return b.resolveUpdateExpr(producer, producer.ProjectList[ref.ColPos], active)
		}
	}
	return nil, false
}

// findUnionOutput follows the referenced slot through projections and sorts
// that forward it. A computed expression or a different producer ends the walk.
func (b *sqlJSONPlanBuilder) findUnionOutput(node *plan.Node, ref *plan.ColRef) (*plan.Node, int32) {
	for remaining := len(b.byID); remaining > 0 && node != nil && ref != nil; remaining-- {
		if (node.NodeType != plan.Node_PROJECT && node.NodeType != plan.Node_SORT) ||
			len(node.Children) != 1 || ref.RelPos != 0 || ref.ColPos < 0 {
			break
		}
		child := b.resolveChild(node.Children[0])
		if child == nil {
			break
		}
		if child.NodeType == plan.Node_UNION || child.NodeType == plan.Node_UNION_ALL {
			return child, ref.ColPos
		}
		if int(ref.ColPos) >= len(child.ProjectList) {
			break
		}
		node, ref = child, child.ProjectList[ref.ColPos].GetCol()
	}
	return nil, 0
}

func (b *sqlJSONPlanBuilder) resolveUpdateExpr(node *plan.Node, expr *plan.Expr, active map[sqlJSONUpdateExprKey]bool) (*plan.Expr, bool) {
	key := sqlJSONUpdateExprKey{node: node, expr: expr}
	if expr == nil || active[key] || b.ctx.Err() != nil {
		return nil, false
	}
	active[key] = true
	defer delete(active, key)
	switch impl := expr.Expr.(type) {
	case *plan.Expr_Col:
		if impl.Col == nil {
			return nil, false
		}
		if impl.Col.Name == "" {
			return b.resolveUpdateRef(node, impl.Col, active)
		}
		// Set output headings may survive through ORDER BY and LIMIT.
		if union, pos := b.findUnionOutput(node, impl.Col); union != nil {
			if int(pos) >= len(union.ProjectList) {
				return nil, false
			}
			return b.resolveUpdateExpr(union, union.ProjectList[pos], active)
		}
		// LOCK_OP forwards its child's columns. Its projected references may
		// carry display names for computed expressions; follow the child when
		// available while retaining names from plans without that lineage.
		if node != nil && node.NodeType == plan.Node_LOCK_OP {
			if resolved, ok := b.resolveUpdateRef(node, impl.Col, active); ok {
				return resolved, true
			}
		}
	case *plan.Expr_F:
		if impl.F == nil {
			return nil, false
		}
		args, ok := b.resolveUpdateExprList(node, impl.F.Args, active)
		if !ok {
			return nil, false
		}
		resolved, function := *expr, *impl.F
		function.Args = args
		resolved.Expr = &plan.Expr_F{F: &function}
		return &resolved, true
	case *plan.Expr_List:
		if impl.List == nil {
			return nil, false
		}
		args, ok := b.resolveUpdateExprList(node, impl.List.List, active)
		if !ok {
			return nil, false
		}
		resolved, list := *expr, *impl.List
		list.List = args
		resolved.Expr = &plan.Expr_List{List: &list}
		return &resolved, true
	case *plan.Expr_W:
		if impl.W == nil || impl.W.WindowFunc == nil {
			return nil, false
		}
		function, ok := b.resolveUpdateExpr(node, impl.W.WindowFunc, active)
		if !ok {
			return nil, false
		}
		partition, ok := b.resolveUpdateExprList(node, impl.W.PartitionBy, active)
		if !ok {
			return nil, false
		}
		resolved, window := *expr, *impl.W
		window.WindowFunc, window.PartitionBy = function, partition
		window.OrderBy = make([]*plan.OrderBySpec, len(impl.W.OrderBy))
		for i, order := range impl.W.OrderBy {
			if order == nil {
				return nil, false
			}
			value, ok := b.resolveUpdateExpr(node, order.Expr, active)
			if !ok {
				return nil, false
			}
			copyOrder := *order
			copyOrder.Expr = value
			window.OrderBy[i] = &copyOrder
		}
		resolved.Expr = &plan.Expr_W{W: &window}
		return &resolved, true
	}
	return expr, true
}

func (b *sqlJSONPlanBuilder) resolveUpdateExprList(node *plan.Node, list []*plan.Expr, active map[sqlJSONUpdateExprKey]bool) ([]*plan.Expr, bool) {
	resolved := make([]*plan.Expr, len(list))
	for i, expr := range list {
		var ok bool
		resolved[i], ok = b.resolveUpdateExpr(node, expr, active)
		if !ok {
			return nil, false
		}
	}
	return resolved, true
}

func sqlJSONExpr(ctx context.Context, expr *plan.Expr, options *ExplainOptions) (value string, err error) {
	if expr == nil {
		return "", nil
	}
	defer func() {
		if recovered := recover(); recovered != nil {
			value = ""
			err = moerr.NewInvalidInputf(ctx, "failed to serialize plan expression: %v", recovered)
		}
	}()
	buf := bytes.NewBuffer(make([]byte, 0, 128))
	if err := describeExpr(ctx, expr, options, buf); err != nil {
		return "", err
	}
	value = strings.TrimSpace(buf.String())
	if value == "" {
		return "", moerr.NewInvalidInput(ctx, "plan expression serialized to empty text")
	}
	return value, nil
}

func sqlJSONTableName(node *plan.Node) string {
	if node == nil {
		return ""
	}
	if node.IndexScanInfo.IsIndexScan {
		if node.IndexScanInfo.BelongToTable != "" && node.IndexScanInfo.IndexName != "" {
			return node.IndexScanInfo.BelongToTable + "." + node.IndexScanInfo.IndexName
		}
		if node.IndexScanInfo.BelongToTable != "" {
			return node.IndexScanInfo.BelongToTable
		}
	}
	if node.TableDef != nil {
		if alias := sqlJSONBoundTableAlias(node); alias != "" {
			return alias
		}
	}
	if node.ObjRef != nil {
		if name := sqlJSONObjectRefName(node.ObjRef); name != "" {
			return name
		}
	}
	if node.TableDef != nil {
		if node.TableDef.DbName != "" && node.TableDef.Name != "" {
			return node.TableDef.DbName + "." + node.TableDef.Name
		}
		if node.TableDef.Name != "" {
			return node.TableDef.Name
		}
	}
	if node.DeleteCtx != nil {
		return sqlJSONTargetName(node.DeleteCtx.Ref, node.DeleteCtx.TableDef)
	}
	if node.InsertCtx != nil {
		return sqlJSONTargetName(node.InsertCtx.Ref, node.InsertCtx.TableDef)
	}
	return ""
}

func sqlJSONTargetName(ref *plan.ObjectRef, table *plan.TableDef) string {
	if name := sqlJSONObjectRefName(ref); name != "" {
		return name
	}
	if table == nil {
		return ""
	}
	if table.DbName != "" && table.Name != "" {
		return table.DbName + "." + table.Name
	}
	return table.Name
}

func sqlJSONBoundTableAlias(node *plan.Node) string {
	if node == nil || node.TableDef == nil || len(node.TableDef.Cols) == 0 {
		return ""
	}
	physicalNames := make([]string, 0, 8)
	addPhysical := func(db, name string) {
		if name == "" {
			return
		}
		physicalNames = append(physicalNames, name)
		if db != "" {
			physicalNames = append(physicalNames, db+"."+name)
		}
	}
	addPhysical(node.TableDef.DbName, node.TableDef.Name)
	addPhysical(node.TableDef.DbName, node.TableDef.OriginalName)
	if node.IndexScanInfo.IsIndexScan {
		schema := ""
		if node.ParentObjRef != nil {
			schema = node.ParentObjRef.SchemaName
			if schema == "" {
				schema = node.ParentObjRef.DbName
			}
			addPhysical(schema, node.ParentObjRef.ObjName)
		}
		addPhysical(schema, node.IndexScanInfo.BelongToTable)
		addPhysical(node.TableDef.DbName, node.IndexScanInfo.IndexTableName)
	}
	var alias string
	for _, expr := range node.ProjectList {
		col := expr.GetCol()
		if col == nil || col.ColPos < 0 || int(col.ColPos) >= len(node.TableDef.Cols) {
			continue
		}
		name := strings.TrimSpace(col.Name)
		candidate := col.TblName
		// Projected scan bindings are authoritative, including aliases that
		// coincide with physical names. Older ordinary scan plans may carry
		// the physical table in TblName and the authored alias in Name.
		if candidate == "" || name == "" ||
			(!node.IndexScanInfo.IsIndexScan && sqlJSONNameInList(candidate, physicalNames) &&
				!strings.HasPrefix(name, candidate+".")) {
			if dot := strings.LastIndexByte(name, '.'); dot > 0 {
				candidate = name[:dot]
			}
			if candidate == "" ||
				(node.IndexScanInfo.IsIndexScan && strings.HasPrefix(candidate, catalog.IndexTableNamePrefix)) ||
				sqlJSONNameInList(candidate, physicalNames) {
				continue
			}
		}
		if alias == "" {
			alias = candidate
		} else if !strings.EqualFold(alias, candidate) {
			return ""
		}
	}
	return alias
}

func sqlJSONNameInList(name string, names []string) bool {
	for _, candidate := range names {
		if strings.EqualFold(name, candidate) {
			return true
		}
	}
	return false
}

func sqlJSONObjectRefName(ref *plan.ObjectRef) string {
	if ref == nil {
		return ""
	}
	qualifiedName := ref.SchemaName
	if qualifiedName == "" {
		qualifiedName = ref.DbName
	}
	if qualifiedName != "" && ref.ObjName != "" {
		return qualifiedName + "." + ref.ObjName
	}
	return ref.ObjName
}
