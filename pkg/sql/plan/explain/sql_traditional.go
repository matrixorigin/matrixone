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
	"context"
	"encoding/json"
	"math"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

const explainIndexKeyColsPropKey = "__mo_explain_index_key_cols"

type explainIndexKeyColMeta struct {
	Name    string `json:"n"`
	TypeId  int32  `json:"t"`
	Width   int32  `json:"w,omitempty"`
	Scale   int32  `json:"s,omitempty"`
	NotNull bool   `json:"nn,omitempty"`
}

// ExplainTraditionalRow represents one row of MySQL 8.0's 12-column
// EXPLAIN FORMAT=TRADITIONAL tabular output. Nil pointer fields encode SQL NULL.
type ExplainTraditionalRow struct {
	ID           *int64
	SelectType   string
	Table        *string
	Partitions   *string
	Type         *string
	PossibleKeys *string
	Key          *string
	KeyLen       *string
	Ref          *string
	Rows         *int64
	Filtered     *float64
	Extra        *string
}

// ToValues returns the 12 column values in MySQL EXPLAIN column order,
// using nil for SQL NULL cells.
func (r ExplainTraditionalRow) ToValues() []any {
	return []any{
		derefInt64(r.ID),
		r.SelectType,
		derefString(r.Table),
		derefString(r.Partitions),
		derefString(r.Type),
		derefString(r.PossibleKeys),
		derefString(r.Key),
		derefString(r.KeyLen),
		derefString(r.Ref),
		derefInt64(r.Rows),
		derefFloat64(r.Filtered),
		derefString(r.Extra),
	}
}

func derefInt64(p *int64) any {
	if p == nil {
		return nil
	}
	return *p
}

func derefString(p *string) any {
	if p == nil {
		return nil
	}
	return *p
}

func derefFloat64(p *float64) any {
	if p == nil {
		return nil
	}
	return *p
}

func int64Ptr(v int64) *int64       { return &v }
func stringPtr(v string) *string    { return &v }
func float64Ptr(v float64) *float64 { return &v }

func nonEmptyStringPtr(v string) *string {
	if v == "" {
		return nil
	}
	return &v
}

// BuildSQLTreePlan renders a query plan as a single MySQL-style indented tree
// string for EXPLAIN FORMAT=TREE and EXPLAIN ANALYZE FORMAT=TREE.
func BuildSQLTreePlan(ctx context.Context, query *plan.Query, options *ExplainOptions) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := validateQueryGraphRecursive(ctx, query, make(map[*plan.Query]bool), make(map[*plan.Query]bool)); err != nil {
		return "", err
	}

	textOpts := ExplainOptions{Format: EXPLAIN_FORMAT_TEXT}
	if options != nil {
		textOpts.Verbose = options.Verbose
		textOpts.Analyze = options.Analyze
		textOpts.CompleteLiteralVectors = options.CompleteLiteralVectors
	}

	treeBuf := NewExplainDataBuffer()
	treeBuf.treeStyle = true
	if err := explainPlanTree(query, ctx, treeBuf, &textOpts); err != nil {
		return "", err
	}
	if len(treeBuf.Lines) == 0 {
		return "-> Empty plan", nil
	}
	return strings.Join(treeBuf.Lines, "\n"), nil
}

// validateQueryGraphRecursive validates the root query and every nested
// BackgroundQuery reachable during TREE rendering, rejecting nil background
// entries and true cycles while permitting acyclic DAG sharing of sub-queries.
func validateQueryGraphRecursive(ctx context.Context, query *plan.Query, inStack, done map[*plan.Query]bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if query == nil {
		return moerr.NewInvalidInput(ctx, "nil query plan")
	}
	if inStack[query] {
		return moerr.NewInvalidInput(ctx, "cycle in background query plans")
	}
	if done[query] {
		return nil
	}
	inStack[query] = true

	builder, err := newSQLJSONPlanBuilder(ctx, query)
	if err != nil {
		return err
	}
	if err := validateQueryGraph(builder); err != nil {
		return err
	}
	for idx, bq := range query.BackgroundQueries {
		if bq == nil {
			return moerr.NewInvalidInputf(ctx, "nil background query at index %d", idx)
		}
		if err := validateQueryGraphRecursive(ctx, bq, inStack, done); err != nil {
			return err
		}
	}
	delete(inStack, query)
	done[query] = true
	return nil
}

// validateQueryGraph checks step roots, reachable child references, source-step
// references, duplicate reachable node IDs, and child cycles before traversing
// a plan.
func validateQueryGraph(builder *sqlJSONPlanBuilder) error {
	state := make(map[int32]uint8, len(builder.query.Nodes))
	var walk func(node *plan.Node) error
	walk = func(node *plan.Node) error {
		if node == nil {
			return nil
		}
		if _, dup := builder.duplicates[node.NodeId]; dup {
			return moerr.NewInvalidInputf(builder.ctx, "duplicate reachable plan node id %d", node.NodeId)
		}
		if err := builder.ctx.Err(); err != nil {
			return err
		}
		switch state[node.NodeId] {
		case 1:
			return moerr.NewInvalidInputf(builder.ctx, "cycle in plan at node %d", node.NodeId)
		case 2:
			return nil
		}
		state[node.NodeId] = 1
		switch node.NodeType {
		case plan.Node_SINK_SCAN, plan.Node_RECURSIVE_SCAN, plan.Node_RECURSIVE_CTE:
			for _, srcStep := range node.SourceStep {
				if srcStep < 0 || int(srcStep) >= len(builder.query.Steps) {
					return moerr.NewInvalidInputf(builder.ctx, "node %d references invalid source step %d", node.NodeId, srcStep)
				}
				if builder.resolveRoot(builder.query.Steps[srcStep]) == nil {
					return moerr.NewInvalidInputf(builder.ctx, "node %d references empty source step %d", node.NodeId, srcStep)
				}
			}
		}
		for _, childRef := range node.Children {
			if _, dup := builder.duplicates[childRef]; dup {
				return moerr.NewInvalidInputf(builder.ctx, "ambiguous child node id %d", childRef)
			}
			child := builder.resolveChild(childRef)
			if child == nil {
				return moerr.NewInvalidInputf(builder.ctx, "node %d references missing child %d", node.NodeId, childRef)
			}
			if err := walk(child); err != nil {
				return err
			}
		}
		state[node.NodeId] = 2
		return nil
	}
	for step, rootRef := range builder.query.Steps {
		root := builder.resolveRoot(rootRef)
		if root == nil {
			return moerr.NewInvalidInputf(builder.ctx, "plan step %d references node %d", step, rootRef)
		}
		if err := walk(root); err != nil {
			return err
		}
	}
	return nil
}

type traditionalSubBlock struct {
	id         int64
	selectType string
	root       *plan.Node
}

type dmlPhysicalTarget struct {
	tblID  uint64
	schema string
	name   string
}

type dmlTargetSet struct {
	scanNodes map[*plan.Node]bool
	physicals []dmlPhysicalTarget
}

func newDMLTargetSet() *dmlTargetSet {
	return &dmlTargetSet{
		scanNodes: make(map[*plan.Node]bool),
	}
}

func (s *dmlTargetSet) empty() bool {
	return s == nil || (len(s.scanNodes) == 0 && len(s.physicals) == 0)
}

func (s *dmlTargetSet) matchesTier1(meta traditionalRowMeta) bool {
	if s == nil || meta.isSynthetic {
		return false
	}
	for _, scan := range []*plan.Node{meta.baseScan, meta.indexScan} {
		if scan != nil && s.scanNodes[scan] {
			return true
		}
	}
	return false
}

func physicalMatchesTarget(meta traditionalRowMeta, target dmlPhysicalTarget) bool {
	if meta.isSynthetic || meta.tableName == "" {
		return false
	}
	if target.tblID != 0 && meta.tableID != 0 {
		return target.tblID == meta.tableID
	}
	if target.schema != "" && meta.schema != "" {
		return target.schema == meta.schema && target.name == meta.tableName
	}
	return target.name != "" && target.name == meta.tableName
}

func (s *dmlTargetSet) matchesTier2(meta traditionalRowMeta) bool {
	if s == nil || meta.isSynthetic || meta.tableName == "" {
		return false
	}
	for _, target := range s.physicals {
		if physicalMatchesTarget(meta, target) {
			return true
		}
	}
	return false
}

func scanMatchesPhysicalTarget(scan *plan.Node, target dmlPhysicalTarget, hasTarget bool) bool {
	if scan == nil {
		return false
	}
	if !hasTarget {
		return true
	}
	var acc sqlJSONTableAccess
	if scan.IndexScanInfo.IsIndexScan {
		acc.indexScan = scan
	} else {
		acc.baseScan = scan
	}
	return physicalMatchesTarget(rowMetaFromAccess(&acc), target)
}

type traditionalRowMeta struct {
	baseScan    *plan.Node
	indexScan   *plan.Node
	tableID     uint64
	schema      string
	tableName   string
	isSynthetic bool
}

type traditionalPlanBuilder struct {
	builder            *sqlJSONPlanBuilder
	nextID             int64
	consumedSteps      map[int32]bool
	sinkRefCount       map[int32]int
	stepBlockID        map[int32]int64
	rootBlockID        map[*plan.Node]int64
	scheduledSteps     map[int32]bool
	dmlSourceSteps     map[int32]bool
	pending            []traditionalSubBlock
	rows               []ExplainTraditionalRow
	rowMetas           []traditionalRowMeta
	hasSecondaryBlocks bool
	insertTarget       string
	updateTargets      *dmlTargetSet
	deleteTargets      *dmlTargetSet
}

// ensureSubBlock assigns or reuses the canonical block ID for a shared root
// node (and optional step index), queuing root into pending at most once so
// every published <derivedN> reference matches an emitted block with ID N.
func (tb *traditionalPlanBuilder) ensureSubBlock(root *plan.Node, step int32, hasStep bool, selectType string) int64 {
	if hasStep {
		if id, ok := tb.stepBlockID[step]; ok {
			return id
		}
	}
	if id, ok := tb.rootBlockID[root]; ok {
		if hasStep {
			tb.stepBlockID[step] = id
			tb.scheduledSteps[step] = true
		}
		return id
	}
	tb.hasSecondaryBlocks = true
	id := tb.allocID()
	tb.rootBlockID[root] = id
	if hasStep {
		tb.stepBlockID[step] = id
		tb.scheduledSteps[step] = true
	}
	tb.pending = append(tb.pending, traditionalSubBlock{
		id:         id,
		selectType: selectType,
		root:       root,
	})
	return id
}

func (tb *traditionalPlanBuilder) appendRow(row ExplainTraditionalRow, meta traditionalRowMeta) {
	tb.rows = append(tb.rows, row)
	tb.rowMetas = append(tb.rowMetas, meta)
}

// BuildSQLTraditionalPlan produces MySQL 8.0 12-column EXPLAIN FORMAT=TRADITIONAL
// rows, reusing the SQL JSON query-block collector and index classifier.
func BuildSQLTraditionalPlan(ctx context.Context, query *plan.Query) ([]ExplainTraditionalRow, error) {
	builder, err := newSQLJSONPlanBuilder(ctx, query)
	if err != nil {
		return nil, err
	}
	if err := validateQueryGraph(builder); err != nil {
		return nil, err
	}

	if len(query.Steps) == 0 {
		return []ExplainTraditionalRow{noTablesUsedRow(1, "SIMPLE")}, nil
	}

	tb := &traditionalPlanBuilder{
		builder:        builder,
		nextID:         1,
		consumedSteps:  make(map[int32]bool, len(query.Steps)),
		sinkRefCount:   make(map[int32]int, len(query.Steps)),
		stepBlockID:    make(map[int32]int64, len(query.Steps)),
		rootBlockID:    make(map[*plan.Node]int64, len(query.Nodes)),
		scheduledSteps: make(map[int32]bool, len(query.Steps)),
		dmlSourceSteps: make(map[int32]bool, len(query.Steps)),
		updateTargets:  newDMLTargetSet(),
		deleteTargets:  newDMLTargetSet(),
	}
	tb.indexReachableMetadata()

	pendingIdx := 0
	drainPending := func() error {
		for pendingIdx < len(tb.pending) {
			if err := tb.builder.ctx.Err(); err != nil {
				return err
			}
			sub := tb.pending[pendingIdx]
			pendingIdx++
			tb.emitRootBlock(sub.root, sub.id, sub.selectType, false)
		}
		return nil
	}

	lastStep := len(query.Steps) - 1
	tb.consumedSteps[int32(lastStep)] = true
	if root := builder.resolveRoot(query.Steps[lastStep]); root != nil {
		rootID := tb.allocID()
		tb.stepBlockID[int32(lastStep)] = rootID
		tb.rootBlockID[root] = rootID
		tb.scheduledSteps[int32(lastStep)] = true
		tb.emitRootBlock(root, rootID, "SIMPLE", true)
	}

	// Drain any DERIVED / SUBQUERY / UNION sub-blocks queued during traversal.
	if err := drainPending(); err != nil {
		return nil, err
	}

	// Emit remaining unconsumed steps (typically uncorrelated subqueries).
	for stepIdx := 0; stepIdx < lastStep; stepIdx++ {
		if err := tb.builder.ctx.Err(); err != nil {
			return nil, err
		}
		if tb.consumedSteps[int32(stepIdx)] {
			continue
		}
		tb.consumedSteps[int32(stepIdx)] = true
		root := builder.resolveRoot(query.Steps[stepIdx])
		if root == nil || tb.isInternalOnlySubplan(root) {
			continue
		}
		if tb.scheduledSteps[int32(stepIdx)] || tb.rootBlockID[root] != 0 {
			continue
		}
		tb.hasSecondaryBlocks = true
		subID := tb.allocID()
		tb.stepBlockID[int32(stepIdx)] = subID
		tb.rootBlockID[root] = subID
		tb.scheduledSteps[int32(stepIdx)] = true
		tb.emitRootBlock(root, subID, "SUBQUERY", false)
		if err := drainPending(); err != nil {
			return nil, err
		}
	}

	if tb.hasSecondaryBlocks {
		for i := range tb.rows {
			if tb.rows[i].ID != nil && *tb.rows[i].ID == 1 && tb.rows[i].SelectType == "SIMPLE" {
				tb.rows[i].SelectType = "PRIMARY"
			}
		}
	}

	tb.applyDMLSelectTypes()

	if len(tb.rows) == 0 {
		return []ExplainTraditionalRow{noTablesUsedRow(1, "SIMPLE")}, nil
	}
	return tb.rows, nil
}

func (tb *traditionalPlanBuilder) allocID() int64 {
	id := tb.nextID
	tb.nextID++
	return id
}

func (tb *traditionalPlanBuilder) indexReachableMetadata() {
	visited := make(map[int32]bool, len(tb.builder.query.Nodes))
	var visit func(*plan.Node)
	visit = func(node *plan.Node) {
		if node == nil || visited[node.NodeId] {
			return
		}
		visited[node.NodeId] = true
		switch node.NodeType {
		case plan.Node_SINK_SCAN, plan.Node_RECURSIVE_SCAN, plan.Node_RECURSIVE_CTE:
			for _, step := range node.SourceStep {
				tb.sinkRefCount[step]++
			}
		case plan.Node_INSERT:
			if node.InsertCtx != nil && !isHiddenOrIndexTarget(node.InsertCtx.Ref, node.InsertCtx.TableDef) {
				if tb.builder.query.StmtType == plan.Query_UPDATE {
					tb.recordDMLSourceSinkSteps(node)
				} else if tb.insertTarget == "" {
					tb.insertTarget = unqualifiedTargetName(node.InsertCtx.Ref, node.InsertCtx.TableDef)
				}
			}
		case plan.Node_PRE_INSERT:
			if node.PreInsertCtx != nil && !isHiddenOrIndexTarget(node.PreInsertCtx.Ref, node.PreInsertCtx.TableDef) {
				if tb.builder.query.StmtType == plan.Query_UPDATE {
					tb.recordDMLSourceSinkSteps(node)
				} else if tb.insertTarget == "" {
					tb.insertTarget = unqualifiedTargetName(node.PreInsertCtx.Ref, node.PreInsertCtx.TableDef)
				}
			}
		case plan.Node_MULTI_UPDATE:
			if tb.builder.query.StmtType == plan.Query_UPDATE || tb.builder.query.StmtType == plan.Query_DELETE {
				tb.recordDMLSourceSinkSteps(node)
			}
			var child *plan.Node
			if len(node.Children) > 0 {
				child = tb.builder.resolveChild(node.Children[0])
			}
			for _, u := range node.UpdateCtxList {
				if u == nil || isHiddenOrIndexTarget(u.ObjRef, u.TableDef) {
					continue
				}
				name := unqualifiedTargetName(u.ObjRef, u.TableDef)
				if name == "" {
					continue
				}
				switch tb.builder.query.StmtType {
				case plan.Query_INSERT:
					if tb.insertTarget == "" {
						tb.insertTarget = name
					}
				case plan.Query_DELETE:
					tb.recordUpdateCtxTarget(tb.deleteTargets, child, u)
				default:
					tb.recordUpdateCtxTarget(tb.updateTargets, child, u)
				}
			}
		case plan.Node_DELETE:
			if node.DeleteCtx != nil && !isHiddenOrIndexTarget(node.DeleteCtx.Ref, node.DeleteCtx.TableDef) {
				tb.recordDMLSourceSinkSteps(node)
				targets := tb.deleteTargets
				if tb.builder.query.StmtType == plan.Query_UPDATE {
					targets = tb.updateTargets
				}
				var child *plan.Node
				if len(node.Children) > 0 {
					child = tb.builder.resolveChild(node.Children[0])
				}
				phys, hasPhys := physicalTargetFrom(node.DeleteCtx.Ref, node.DeleteCtx.TableDef)
				resolved := false
				if child != nil {
					for _, slot := range []int32{node.DeleteCtx.RowIdIdx, node.DeleteCtx.PrimaryKeyIdx} {
						if slot < 0 {
							continue
						}
						if scan := tb.resolveDMLColToScan(child, plan.ColRef{RelPos: 0, ColPos: slot}, make(map[int32]bool)); scanMatchesPhysicalTarget(scan, phys, hasPhys) {
							targets.scanNodes[scan] = true
							resolved = true
							break
						}
					}
				}
				if !resolved && hasPhys {
					targets.physicals = append(targets.physicals, phys)
				}
			}
		}
		for _, childRef := range node.Children {
			visit(tb.builder.resolveChild(childRef))
		}
	}
	lastStep := len(tb.builder.query.Steps) - 1
	for stepIdx, rootRef := range tb.builder.query.Steps {
		root := tb.builder.resolveRoot(rootRef)
		visit(root)
		// Legacy multi-table UPDATE/DELETE splits DELETE, INSERT, and index
		// maintenance into sibling top-level steps reading a shared DML source
		// SINK. Mark those internal writer steps consumed so they are not
		// emitted as spurious SUBQUERY blocks.
		if stepIdx < lastStep && root != nil &&
			(tb.builder.query.StmtType == plan.Query_UPDATE || tb.builder.query.StmtType == plan.Query_DELETE) &&
			isDMLWriterStepRoot(root, tb.builder) {
			tb.consumedSteps[int32(stepIdx)] = true
		}
	}
}

func isDMLWriterStepRoot(root *plan.Node, builder *sqlJSONPlanBuilder) bool {
	cur := root
	visited := make(map[int32]bool)
	for cur != nil && !visited[cur.NodeId] {
		visited[cur.NodeId] = true
		switch cur.NodeType {
		case plan.Node_DELETE, plan.Node_INSERT, plan.Node_PRE_INSERT,
			plan.Node_PRE_INSERT_UK, plan.Node_PRE_INSERT_SK,
			plan.Node_MULTI_UPDATE, plan.Node_POSTDML:
			return true
		case plan.Node_PROJECT, plan.Node_LOCK_OP, plan.Node_SINK:
			if len(cur.Children) == 1 {
				cur = builder.resolveChild(cur.Children[0])
				continue
			}
		}
		return false
	}
	return false
}

// recordDMLSourceSinkSteps identifies internal DML fanout SINK steps directly
// feeding a DML writer node (through unary wrappers like LOCK_OP, PROJECT,
// AGG, FILTER) so EXPLAIN FORMAT=TRADITIONAL inlines the DML's own FROM/JOIN
// tables into block 1 instead of wrapping them in a synthetic <derived> row.
func (tb *traditionalPlanBuilder) recordDMLSourceSinkSteps(writer *plan.Node) {
	if writer == nil {
		return
	}
	visited := make(map[int32]bool)
	var walk func(*plan.Node)
	walk = func(n *plan.Node) {
		if n == nil || visited[n.NodeId] {
			return
		}
		visited[n.NodeId] = true
		switch n.NodeType {
		case plan.Node_SINK_SCAN:
			for _, step := range n.SourceStep {
				tb.dmlSourceSteps[step] = true
			}
			return
		case plan.Node_DELETE, plan.Node_INSERT, plan.Node_PRE_INSERT,
			plan.Node_PRE_INSERT_UK, plan.Node_PRE_INSERT_SK,
			plan.Node_MULTI_UPDATE, plan.Node_POSTDML,
			plan.Node_LOCK_OP, plan.Node_PROJECT, plan.Node_FILTER,
			plan.Node_AGG, plan.Node_DISTINCT, plan.Node_SORT,
			plan.Node_BROADCAST, plan.Node_SPLIT, plan.Node_GATHER,
			plan.Node_MATERIAL, plan.Node_SINK:
			if len(n.Children) == 1 {
				walk(tb.builder.resolveChild(n.Children[0]))
			}
		case plan.Node_JOIN:
			if len(n.Children) == 2 {
				left := tb.builder.resolveChild(n.Children[0])
				right := tb.builder.resolveChild(n.Children[1])
				if tb.isInternalHiddenIndexBranch(right) {
					walk(left)
				} else if tb.isInternalHiddenIndexBranch(left) {
					walk(right)
				}
			}
		}
	}
	walk(writer)
}

func (tb *traditionalPlanBuilder) isInternalHiddenIndexBranch(root *plan.Node) bool {
	if root == nil {
		return false
	}
	visited := make(map[int32]bool)
	hasHiddenIdx := false
	hasUserOp := false
	var walk func(*plan.Node)
	walk = func(n *plan.Node) {
		if n == nil || visited[n.NodeId] {
			return
		}
		visited[n.NodeId] = true
		switch n.NodeType {
		case plan.Node_TABLE_SCAN, plan.Node_EXTERNAL_SCAN, plan.Node_MATERIAL_SCAN:
			if !n.IndexScanInfo.IsIndexScan && isInternalHiddenIndexScan(n) {
				hasHiddenIdx = true
				return
			}
			hasUserOp = true
			return
		case plan.Node_FUNCTION_SCAN, plan.Node_VALUE_SCAN, plan.Node_SINK_SCAN:
			hasUserOp = true
			return
		}
		for _, c := range n.Children {
			walk(tb.builder.resolveChild(c))
		}
	}
	walk(root)
	return hasHiddenIdx && !hasUserOp
}

func (tb *traditionalPlanBuilder) recordUpdateCtxTarget(targets *dmlTargetSet, child *plan.Node, u *plan.UpdateCtx) {
	if targets == nil || u == nil {
		return
	}
	phys, hasPhys := physicalTargetFrom(u.ObjRef, u.TableDef)
	resolved := false
	if child != nil {
		probeCols := u.DeleteCols
		if len(probeCols) == 0 {
			probeCols = u.InsertCols
		}
		for _, col := range probeCols {
			if scan := tb.resolveDMLColToScan(child, col, make(map[int32]bool)); scanMatchesPhysicalTarget(scan, phys, hasPhys) {
				targets.scanNodes[scan] = true
				resolved = true
				break
			}
		}
	}
	if !resolved && hasPhys {
		targets.physicals = append(targets.physicals, phys)
	}
}

func (tb *traditionalPlanBuilder) resolveDMLColToScan(node *plan.Node, col plan.ColRef, visited map[int32]bool) *plan.Node {
	if node == nil || visited[node.NodeId] {
		return nil
	}
	visited[node.NodeId] = true

	// If ColRef still uses an unremapped BindingTag, match directly against
	// descendant scans carrying that tag.
	if col.RelPos > 1 || (col.RelPos > 0 && node.NodeType != plan.Node_JOIN) {
		if scan := tb.findScanByBindingTag(node, col.RelPos, make(map[int32]bool)); scan != nil {
			return scan
		}
	}

	switch node.NodeType {
	case plan.Node_TABLE_SCAN, plan.Node_EXTERNAL_SCAN, plan.Node_MATERIAL_SCAN:
		if node.IndexScanInfo.IsIndexScan || !isInternalHiddenIndexScan(node) {
			return node
		}
		return nil

	case plan.Node_SINK_SCAN:
		if len(node.SourceStep) > 0 {
			step := node.SourceStep[0]
			if step >= 0 && int(step) < len(tb.builder.query.Steps) {
				if src := tb.builder.resolveRoot(tb.builder.query.Steps[step]); src != nil {
					if col.ColPos >= 0 && int(col.ColPos) < len(node.ProjectList) {
						if nextCol := node.ProjectList[col.ColPos].GetCol(); nextCol != nil {
							return tb.resolveDMLColToScan(src, *nextCol, visited)
						}
					}
					return tb.resolveDMLColToScan(src, col, visited)
				}
			}
		}
		return nil

	case plan.Node_AGG:
		var aggExpr *plan.Expr
		if col.ColPos >= 0 && int(col.ColPos) < len(node.ProjectList) {
			if projCol := node.ProjectList[col.ColPos].GetCol(); projCol != nil {
				col = *projCol
			} else {
				aggExpr = node.ProjectList[col.ColPos]
			}
		}
		if aggExpr == nil && col.ColPos >= 0 {
			// Match MatrixOne's AGG output layout (query_builder.go:1730-1780):
			// RelPos=-1 indexes GroupBy[ColPos], while RelPos=-2 uses combined
			// output offset ColPos = aggIdx + len(GroupBy). Legacy dedup AGGs
			// (build_dml_util.go:1868) have empty AggList and reference GroupBy
			// directly via RelPos=-2.
			groupSize := len(node.GroupBy)
			switch col.RelPos {
			case -1:
				if int(col.ColPos) < groupSize {
					aggExpr = node.GroupBy[col.ColPos]
				}
			case -2:
				if len(node.AggList) == 0 {
					if int(col.ColPos) < groupSize {
						aggExpr = node.GroupBy[col.ColPos]
					}
				} else if aggIdx := int(col.ColPos) - groupSize; aggIdx >= 0 && aggIdx < len(node.AggList) {
					aggExpr = node.AggList[aggIdx]
				}
			case 0:
				if int(col.ColPos) < groupSize {
					aggExpr = node.GroupBy[col.ColPos]
				} else if aggIdx := int(col.ColPos) - groupSize; aggIdx >= 0 && aggIdx < len(node.AggList) {
					aggExpr = node.AggList[aggIdx]
				}
			}
		}
		if aggExpr != nil && len(node.Children) > 0 {
			if nextCol := unwrapColRefFromExpr(aggExpr); nextCol != nil {
				return tb.resolveDMLColToScan(tb.builder.resolveChild(node.Children[0]), *nextCol, visited)
			}
		}
		return nil

	case plan.Node_JOIN:
		if col.ColPos >= 0 && int(col.ColPos) < len(node.ProjectList) {
			if nextCol := node.ProjectList[col.ColPos].GetCol(); nextCol != nil {
				if nextCol.RelPos == 0 && len(node.Children) > 0 {
					return tb.resolveDMLColToScan(tb.builder.resolveChild(node.Children[0]), *nextCol, visited)
				}
				if nextCol.RelPos == 1 && len(node.Children) > 1 {
					return tb.resolveDMLColToScan(tb.builder.resolveChild(node.Children[1]), *nextCol, visited)
				}
				return tb.findScanByBindingTag(node, nextCol.RelPos, make(map[int32]bool))
			}
		}
		if col.RelPos == 0 && len(node.Children) > 0 {
			return tb.resolveDMLColToScan(tb.builder.resolveChild(node.Children[0]), col, visited)
		}
		if col.RelPos == 1 && len(node.Children) > 1 {
			return tb.resolveDMLColToScan(tb.builder.resolveChild(node.Children[1]), col, visited)
		}
		return nil
	}

	if len(node.ProjectList) > 0 {
		if col.ColPos < 0 || int(col.ColPos) >= len(node.ProjectList) {
			return nil
		}
		expr := node.ProjectList[col.ColPos]
		nextCol := expr.GetCol()
		if nextCol == nil {
			return nil
		}
		if len(node.Children) == 0 {
			return nil
		}
		childIdx := 0
		if nextCol.RelPos == 1 && len(node.Children) > 1 {
			childIdx = 1
		}
		return tb.resolveDMLColToScan(tb.builder.resolveChild(node.Children[childIdx]), *nextCol, visited)
	}

	if len(node.Children) == 1 {
		return tb.resolveDMLColToScan(tb.builder.resolveChild(node.Children[0]), col, visited)
	}
	return nil
}

func unwrapColRefFromExpr(expr *plan.Expr) *plan.ColRef {
	for expr != nil {
		if col := expr.GetCol(); col != nil {
			return col
		}
		if fn := expr.GetF(); fn != nil && len(fn.Args) == 1 {
			expr = fn.Args[0]
			continue
		}
		return nil
	}
	return nil
}

func (tb *traditionalPlanBuilder) findScanByBindingTag(node *plan.Node, tag int32, visited map[int32]bool) *plan.Node {
	if node == nil || visited[node.NodeId] {
		return nil
	}
	visited[node.NodeId] = true
	switch node.NodeType {
	case plan.Node_TABLE_SCAN, plan.Node_EXTERNAL_SCAN, plan.Node_MATERIAL_SCAN:
		if nodeHasTag(node, tag) && (node.IndexScanInfo.IsIndexScan || !isInternalHiddenIndexScan(node)) {
			return node
		}
	case plan.Node_SINK_SCAN:
		for _, step := range node.SourceStep {
			if step >= 0 && int(step) < len(tb.builder.query.Steps) {
				if scan := tb.findScanByBindingTag(tb.builder.resolveRoot(tb.builder.query.Steps[step]), tag, visited); scan != nil {
					return scan
				}
			}
		}
	}
	for _, childRef := range node.Children {
		if scan := tb.findScanByBindingTag(tb.builder.resolveChild(childRef), tag, visited); scan != nil {
			return scan
		}
	}
	return nil
}

func isHiddenOrIndexTarget(ref *plan.ObjectRef, tbl *plan.TableDef) bool {
	if tbl != nil {
		if tbl.Hidden || tbl.TableType == catalog.SystemIndexRel {
			return true
		}
		if tbl.Name != "" && (strings.HasPrefix(tbl.Name, catalog.IndexTableNamePrefix) || catalog.IsHiddenTable(tbl.Name)) {
			return true
		}
	}
	if ref != nil && ref.ObjName != "" {
		if strings.HasPrefix(ref.ObjName, catalog.IndexTableNamePrefix) || catalog.IsHiddenTable(ref.ObjName) {
			return true
		}
	}
	return false
}

func physicalTargetFrom(ref *plan.ObjectRef, tbl *plan.TableDef) (dmlPhysicalTarget, bool) {
	var target dmlPhysicalTarget
	if tbl != nil && tbl.TblId != 0 {
		target.tblID = tbl.TblId
	} else if ref != nil && ref.Obj > 0 {
		target.tblID = uint64(ref.Obj)
	}
	if ref != nil {
		if ref.SchemaName != "" {
			target.schema = strings.ToLower(ref.SchemaName)
		} else if ref.DbName != "" {
			target.schema = strings.ToLower(ref.DbName)
		}
		if ref.ObjName != "" {
			target.name = strings.ToLower(ref.ObjName)
		}
	}
	if tbl != nil {
		if target.schema == "" && tbl.DbName != "" {
			target.schema = strings.ToLower(tbl.DbName)
		}
		if target.name == "" && tbl.Name != "" {
			target.name = strings.ToLower(tbl.Name)
		}
	}
	return target, target.tblID != 0 || target.name != ""
}

func rowMetaFromAccess(access *sqlJSONTableAccess) traditionalRowMeta {
	meta := traditionalRowMeta{
		baseScan:  access.baseScan,
		indexScan: access.indexScan,
	}
	if access.baseScan != nil {
		if phys, ok := physicalTargetFrom(access.baseScan.ObjRef, access.baseScan.TableDef); ok {
			meta.tableID = phys.tblID
			meta.schema = phys.schema
			meta.tableName = phys.name
		}
		return meta
	}
	if access.indexScan != nil {
		if access.indexScan.ParentObjRef != nil {
			if phys, ok := physicalTargetFrom(access.indexScan.ParentObjRef, nil); ok {
				meta.tableID = phys.tblID
				meta.schema = phys.schema
				meta.tableName = phys.name
			}
		}
		if meta.tableName == "" && access.indexScan.IndexScanInfo.BelongToTable != "" {
			meta.tableName = strings.ToLower(access.indexScan.IndexScanInfo.BelongToTable)
		}
		if meta.schema == "" && access.indexScan.TableDef != nil && access.indexScan.TableDef.DbName != "" {
			meta.schema = strings.ToLower(access.indexScan.TableDef.DbName)
		}
	}
	return meta
}

func unqualifiedTargetName(ref *plan.ObjectRef, tbl *plan.TableDef) string {
	if ref != nil && ref.ObjName != "" {
		return ref.ObjName
	}
	if tbl != nil && tbl.Name != "" {
		return tbl.Name
	}
	return ""
}

func (tb *traditionalPlanBuilder) isInternalOnlySubplan(root *plan.Node) bool {
	visited := make(map[int32]bool)
	hasUserOp := false
	var walk func(*plan.Node)
	walk = func(node *plan.Node) {
		if node == nil || visited[node.NodeId] {
			return
		}
		visited[node.NodeId] = true
		switch node.NodeType {
		case plan.Node_TABLE_SCAN, plan.Node_EXTERNAL_SCAN, plan.Node_MATERIAL_SCAN:
			if node.IndexScanInfo.IsIndexScan || !isInternalHiddenIndexScan(node) {
				hasUserOp = true
				return
			}
		case plan.Node_FUNCTION_SCAN, plan.Node_VALUE_SCAN:
			hasUserOp = true
			return
		case plan.Node_PRE_INSERT_UK, plan.Node_PRE_INSERT_SK, plan.Node_FUZZY_FILTER:
			return
		}
		for _, childRef := range node.Children {
			walk(tb.builder.resolveChild(childRef))
		}
	}
	walk(root)
	return !hasUserOp
}

func (tb *traditionalPlanBuilder) emitRootBlock(root *plan.Node, blockID int64, selectType string, topLevel bool) {
	unionNode, outerSort, outerTemp := tb.findLeadingUnion(root)
	if unionNode != nil {
		tb.hasSecondaryBlocks = true
		branches, hasDistinct := tb.flattenUnionBranches(unionNode)
		if len(branches) > 0 {
			branchIDs := make([]int64, 0, len(branches))
			for idx, br := range branches {
				bID := blockID
				bSelectType := selectType
				if idx == 0 {
					if topLevel && bSelectType == "SIMPLE" {
						bSelectType = "PRIMARY"
					}
				} else {
					bID = tb.allocID()
					bSelectType = "UNION"
				}
				branchIDs = append(branchIDs, bID)
				tb.emitSingleBlock(br, bID, bSelectType)
			}
			if hasDistinct || outerSort || outerTemp {
				unionLabel := formatUnionResultTable(branchIDs)
				var extras []string
				if hasDistinct || outerTemp {
					extras = append(extras, "Using temporary")
				}
				if outerSort {
					extras = append(extras, "Using filesort")
				}
				tb.appendRow(ExplainTraditionalRow{
					ID:         nil,
					SelectType: "UNION RESULT",
					Table:      stringPtr(unionLabel),
					Type:       stringPtr("ALL"),
					Extra:      nonEmptyStringPtr(strings.Join(extras, "; ")),
				}, traditionalRowMeta{isSynthetic: true})
			}
			return
		}
	}
	tb.emitSingleBlock(root, blockID, selectType)
}

func (tb *traditionalPlanBuilder) findLeadingUnion(node *plan.Node) (*plan.Node, bool, bool) {
	cur := node
	outerSort := false
	outerTemp := false
	visited := make(map[int32]bool)
	for cur != nil && !visited[cur.NodeId] {
		visited[cur.NodeId] = true
		switch cur.NodeType {
		case plan.Node_UNION, plan.Node_UNION_ALL:
			return cur, outerSort, outerTemp
		case plan.Node_SORT:
			outerSort = true
		case plan.Node_DISTINCT, plan.Node_AGG, plan.Node_WINDOW:
			outerTemp = true
		case plan.Node_PROJECT, plan.Node_FILTER, plan.Node_SINK, plan.Node_INSERT,
			plan.Node_PRE_INSERT, plan.Node_POSTDML, plan.Node_LOCK_OP,
			plan.Node_BROADCAST, plan.Node_SPLIT, plan.Node_GATHER, plan.Node_MATERIAL:
		default:
			return nil, false, false
		}
		if len(cur.Children) != 1 {
			return nil, false, false
		}
		cur = tb.builder.resolveChild(cur.Children[0])
	}
	return nil, false, false
}

func (tb *traditionalPlanBuilder) flattenUnionBranches(node *plan.Node) ([]*plan.Node, bool) {
	if node == nil {
		return nil, false
	}
	if node.NodeType != plan.Node_UNION && node.NodeType != plan.Node_UNION_ALL {
		return []*plan.Node{node}, false
	}
	hasDistinct := node.NodeType == plan.Node_UNION
	var branches []*plan.Node
	for _, childRef := range node.Children {
		child := tb.builder.resolveChild(childRef)
		subBranches, subDistinct := tb.flattenUnionBranches(child)
		branches = append(branches, subBranches...)
		if subDistinct {
			hasDistinct = true
		}
	}
	return branches, hasDistinct
}

func formatUnionResultTable(ids []int64) string {
	parts := make([]string, len(ids))
	for i, id := range ids {
		parts[i] = strconv.FormatInt(id, 10)
	}
	return "<union" + strings.Join(parts, ",") + ">"
}

type traditionalAccess struct {
	access       *sqlJSONTableAccess
	syntheticTbl string
	syntheticRef *plan.Node
}

type blockCollector struct {
	tb           *traditionalPlanBuilder
	jsonCol      *sqlJSONQueryBlockCollector
	blockID      int64
	visited      map[int32]bool
	inlinedSteps map[int32]bool
	hasSort      bool
	hasTemp      bool
	hasFilter    bool
	hasUserJoin  bool
}

func (tb *traditionalPlanBuilder) emitSingleBlock(root *plan.Node, blockID int64, selectType string) {
	bc := &blockCollector{
		tb:      tb,
		blockID: blockID,
		jsonCol: &sqlJSONQueryBlockCollector{
			builder:       tb.builder,
			visited:       make(map[int32]bool),
			consumedSteps: tb.consumedSteps,
			joinRefs:      make(map[*sqlJSONTableAccess]*joinAccessRefs),
		},
		visited:      make(map[int32]bool),
		inlinedSteps: make(map[int32]bool),
	}
	accesses := bc.collect(root)
	if len(accesses) == 0 {
		row := noTablesUsedRow(blockID, selectType)
		if bc.hasSort || bc.hasTemp {
			extras := []string{"No tables used"}
			if bc.hasTemp {
				extras = append(extras, "Using temporary")
			}
			if bc.hasSort {
				extras = append(extras, "Using filesort")
			}
			row.Extra = stringPtr(strings.Join(extras, "; "))
		}
		tb.appendRow(row, traditionalRowMeta{isSynthetic: true})
		return
	}

	for idx, item := range accesses {
		row, meta := tb.buildRowFromAccess(item, bc.jsonCol.joinRefs, blockID, selectType, idx == 0, idx > 0 && bc.hasUserJoin, bc.hasFilter, bc.hasTemp, bc.hasSort)
		tb.appendRow(row, meta)
	}
}

func (bc *blockCollector) collect(node *plan.Node) []*traditionalAccess {
	if node == nil || bc.visited[node.NodeId] {
		return nil
	}
	bc.visited[node.NodeId] = true

	if len(node.FilterList) > 0 &&
		node.NodeType != plan.Node_TABLE_SCAN &&
		node.NodeType != plan.Node_EXTERNAL_SCAN &&
		node.NodeType != plan.Node_MATERIAL_SCAN {
		bc.hasFilter = true
	}

	switch node.NodeType {
	case plan.Node_TABLE_SCAN, plan.Node_EXTERNAL_SCAN, plan.Node_MATERIAL_SCAN:
		if node.IndexScanInfo.IsIndexScan {
			return []*traditionalAccess{{access: &sqlJSONTableAccess{indexScan: node}}}
		}
		if isInternalHiddenIndexScan(node) {
			return nil
		}
		return []*traditionalAccess{{access: &sqlJSONTableAccess{baseScan: node}}}

	case plan.Node_FUNCTION_SCAN, plan.Node_EXTERNAL_FUNCTION:
		if node.TableDef != nil && node.TableDef.TblFunc != nil && node.TableDef.TblFunc.Name != "" {
			return []*traditionalAccess{{
				syntheticTbl: node.TableDef.TblFunc.Name,
				syntheticRef: node,
			}}
		}
		return nil

	case plan.Node_SORT:
		bc.hasSort = true
		return bc.collectChildren(node)

	case plan.Node_AGG:
		if len(node.GroupBy) > 0 || len(node.AggList) > 0 {
			bc.hasTemp = true
		}
		return bc.collectChildren(node)

	case plan.Node_DISTINCT, plan.Node_WINDOW, plan.Node_INTERSECT, plan.Node_INTERSECT_ALL,
		plan.Node_MINUS, plan.Node_MINUS_ALL:
		bc.hasTemp = true
		return bc.collectChildren(node)

	case plan.Node_SINK_SCAN, plan.Node_RECURSIVE_SCAN:
		var accesses []*traditionalAccess
		for _, step := range node.SourceStep {
			if step < 0 || int(step) >= len(bc.tb.builder.query.Steps) {
				continue
			}
			source := bc.tb.builder.resolveRoot(bc.tb.builder.query.Steps[step])
			if source == nil {
				continue
			}
			bc.tb.consumedSteps[step] = true
			if node.NodeType == plan.Node_SINK_SCAN && bc.blockID == 1 && bc.tb.dmlSourceSteps[step] {
				if bc.inlinedSteps[step] {
					continue
				}
				bc.inlinedSteps[step] = true
				bc.tb.stepBlockID[step] = bc.blockID
				bc.tb.rootBlockID[source] = bc.blockID
				bc.tb.scheduledSteps[step] = true
				accesses = append(accesses, bc.collect(source)...)
				continue
			}
			if derivedID, exists := bc.tb.stepBlockID[step]; exists {
				accesses = append(accesses, &traditionalAccess{
					syntheticTbl: "<derived" + strconv.FormatInt(derivedID, 10) + ">",
					syntheticRef: source,
				})
				continue
			}
			if bc.tb.sinkRefCount[step] > 1 || bc.tb.nodeHasDerivedBoundary(source) || node.NodeType == plan.Node_RECURSIVE_SCAN {
				derivedID := bc.tb.ensureSubBlock(source, step, true, "DERIVED")
				accesses = append(accesses, &traditionalAccess{
					syntheticTbl: "<derived" + strconv.FormatInt(derivedID, 10) + ">",
					syntheticRef: source,
				})
				continue
			}
			if bc.inlinedSteps[step] {
				accesses = append(accesses, &traditionalAccess{
					syntheticTbl: "<derived" + strconv.FormatInt(bc.blockID, 10) + ">",
					syntheticRef: source,
				})
				continue
			}
			bc.inlinedSteps[step] = true
			accesses = append(accesses, bc.collect(source)...)
		}
		return accesses

	case plan.Node_RECURSIVE_CTE:
		var refID int64
		for idx, step := range node.SourceStep {
			if step < 0 || int(step) >= len(bc.tb.builder.query.Steps) {
				continue
			}
			source := bc.tb.builder.resolveRoot(bc.tb.builder.query.Steps[step])
			if source == nil {
				continue
			}
			bc.tb.consumedSteps[step] = true
			subType := "DERIVED"
			if idx > 0 {
				subType = "UNION"
			}
			subID := bc.tb.ensureSubBlock(source, step, true, subType)
			if refID == 0 {
				refID = subID
			}
		}
		if refID == 0 {
			refID = bc.blockID
		}
		return []*traditionalAccess{{
			syntheticTbl: "<derived" + strconv.FormatInt(refID, 10) + ">",
			syntheticRef: node,
		}}

	case plan.Node_JOIN:
		if len(node.Children) == 2 {
			leftChild := bc.tb.builder.resolveChild(node.Children[0])
			rightChild := bc.tb.builder.resolveChild(node.Children[1])
			if node.JoinType == plan.Node_INDEX {
				left := bc.collect(leftChild)
				right := bc.collect(rightChild)
				return wrapJSONAccesses(mergeIndexBackLookup(unwrapJSONAccesses(left), unwrapJSONAccesses(right)))
			}
			if node.JoinType == plan.Node_DEDUP && bc.tb.builder.query.StmtType == plan.Query_INSERT {
				// INSERT PK/UK duplicate-check DEDUP join probes the target table
				// (child 0) with the incoming source rows (child 1). Only child 1
				// represents the user's source query.
				return bc.collect(rightChild)
			}
			if bc.tb.builder.query.StmtType == plan.Query_DELETE || bc.tb.builder.query.StmtType == plan.Query_UPDATE {
				if bc.tb.isInternalHiddenIndexBranch(rightChild) {
					// Hidden secondary-index maintenance join on DELETE/UPDATE: only
					// child 0 represents the user's DML query.
					return bc.collect(leftChild)
				}
				if bc.tb.isInternalHiddenIndexBranch(leftChild) {
					return bc.collect(rightChild)
				}
			}
			if node.JoinType == plan.Node_SINGLE || node.JoinType == plan.Node_MARK {
				left := bc.collect(leftChild)
				if rightChild != nil {
					subType := "SUBQUERY"
					if len(node.OnList) > 0 {
						subType = "DEPENDENT SUBQUERY"
					}
					bc.tb.ensureSubBlock(rightChild, -1, false, subType)
				}
				return left
			}

			left := bc.collectJoinSide(leftChild)
			right := bc.collectJoinSide(rightChild)
			bc.hasUserJoin = true
			bc.jsonCol.recordJoinKeyConstraints(node.OnList, leftChild, rightChild, unwrapJSONAccesses(left), unwrapJSONAccesses(right))
			return append(left, right...)
		}
		if node.JoinType != plan.Node_INDEX {
			bc.hasUserJoin = true
		}
		return bc.collectChildren(node)

	case plan.Node_PRE_INSERT_UK, plan.Node_PRE_INSERT_SK, plan.Node_FUZZY_FILTER:
		// Skip internal index maintenance inputs on INSERT/UPDATE.
		if len(node.Children) > 0 {
			return bc.collect(bc.tb.builder.resolveChild(node.Children[0]))
		}
		return nil

	default:
		return bc.collectChildren(node)
	}
}

func unwrapJSONAccesses(items []*traditionalAccess) []*sqlJSONTableAccess {
	out := make([]*sqlJSONTableAccess, 0, len(items))
	for _, item := range items {
		if item != nil && item.access != nil {
			out = append(out, item.access)
		}
	}
	return out
}

func wrapJSONAccesses(items []*sqlJSONTableAccess) []*traditionalAccess {
	out := make([]*traditionalAccess, len(items))
	for i, acc := range items {
		out[i] = &traditionalAccess{access: acc}
	}
	return out
}

func (bc *blockCollector) collectJoinSide(child *plan.Node) []*traditionalAccess {
	if child == nil {
		return nil
	}
	if bc.tb.nodeHasDerivedBoundary(child) {
		if bc.tb.isScalarAggSubquery(child) {
			bc.tb.ensureSubBlock(child, -1, false, "SUBQUERY")
			return nil
		}
		subID := bc.tb.ensureSubBlock(child, -1, false, "DERIVED")
		return []*traditionalAccess{{
			syntheticTbl: "<derived" + strconv.FormatInt(subID, 10) + ">",
			syntheticRef: child,
		}}
	}
	return bc.collect(child)
}

func (bc *blockCollector) collectChildren(node *plan.Node) []*traditionalAccess {
	var accesses []*traditionalAccess
	for _, childRef := range node.Children {
		accesses = append(accesses, bc.collect(bc.tb.builder.resolveChild(childRef))...)
	}
	return accesses
}

func (tb *traditionalPlanBuilder) isScalarAggSubquery(root *plan.Node) bool {
	cur := root
	visited := make(map[int32]bool)
	for cur != nil && !visited[cur.NodeId] {
		visited[cur.NodeId] = true
		switch cur.NodeType {
		case plan.Node_AGG:
			return len(cur.GroupBy) == 0 && len(cur.AggList) > 0
		case plan.Node_PROJECT, plan.Node_FILTER, plan.Node_SINK:
			if len(cur.Children) != 1 {
				return false
			}
			cur = tb.builder.resolveChild(cur.Children[0])
		default:
			return false
		}
	}
	return false
}

func (tb *traditionalPlanBuilder) nodeHasDerivedBoundary(root *plan.Node) bool {
	visited := make(map[int32]bool)
	var check func(*plan.Node) bool
	check = func(node *plan.Node) bool {
		if node == nil || visited[node.NodeId] {
			return false
		}
		visited[node.NodeId] = true
		switch node.NodeType {
		case plan.Node_AGG, plan.Node_DISTINCT, plan.Node_WINDOW,
			plan.Node_UNION, plan.Node_UNION_ALL,
			plan.Node_INTERSECT, plan.Node_INTERSECT_ALL,
			plan.Node_MINUS, plan.Node_MINUS_ALL,
			plan.Node_RECURSIVE_CTE:
			return true
		case plan.Node_TABLE_SCAN, plan.Node_EXTERNAL_SCAN, plan.Node_MATERIAL_SCAN,
			plan.Node_SINK_SCAN, plan.Node_JOIN:
			return false
		}
		if node.Limit != nil || node.Offset != nil {
			return true
		}
		for _, childRef := range node.Children {
			if check(tb.builder.resolveChild(childRef)) {
				return true
			}
		}
		return false
	}
	return check(root)
}

func (tb *traditionalPlanBuilder) buildRowFromAccess(
	item *traditionalAccess,
	joinRefs map[*sqlJSONTableAccess]*joinAccessRefs,
	blockID int64,
	selectType string,
	isFirstInBlock bool,
	isInnerJoinTable bool,
	blockHasFilter bool,
	blockHasTemp bool,
	blockHasSort bool,
) (ExplainTraditionalRow, traditionalRowMeta) {
	if item.syntheticTbl != "" {
		rowsEst, filteredEst := estimateRowsAndFiltered(item.syntheticRef, "ALL", false)
		var extras []string
		if blockHasFilter {
			extras = append(extras, "Using where")
		}
		if isFirstInBlock {
			if blockHasTemp {
				extras = append(extras, "Using temporary")
			}
			if blockHasSort {
				extras = append(extras, "Using filesort")
			}
		}
		if isInnerJoinTable {
			extras = append(extras, "Using join buffer (hash join)")
		}
		return ExplainTraditionalRow{
			ID:         int64Ptr(blockID),
			SelectType: selectType,
			Table:      stringPtr(item.syntheticTbl),
			Type:       stringPtr("ALL"),
			Rows:       rowsEst,
			Filtered:   filteredEst,
			Extra:      nonEmptyStringPtr(strings.Join(extras, "; ")),
		}, traditionalRowMeta{isSynthetic: true}
	}

	access := item.access
	tblName := sqlJSONQueryBlockTableName(access)
	jsonTbl := &sqlJSONTable{TableName: tblName}
	tb.builder.populateTableKeyMetadata(jsonTbl, access)

	effectivePreds := make(map[string]sqlJSONPredicateKind)
	if access.baseScan != nil {
		collectScanColumnPredicates(access.baseScan, access.baseScan.FilterList, effectivePreds)
		collectScanColumnPredicates(access.baseScan, access.baseScan.BlockFilterList, effectivePreds)
	}
	var idxBoundTypes []plan.Type
	if access.indexScan != nil && access.indexScan.IndexScanInfo.IsIndexScan {
		keyCols := logicalIndexParts(access.indexScan.IndexScanInfo.Parts)
		idxPreds, boundTypes := inspectIndexKeyBoundParts(access.indexScan, keyCols)
		idxBoundTypes = boundTypes
		for k, v := range idxPreds {
			effectivePreds[k] = mergePredicateKind(effectivePreds[k], v)
		}
	}

	possibleKeys := strings.Join(jsonTbl.PossibleKeys, ",")
	keyLen := computeKeyLen(tb.builder.query, access, jsonTbl.Key, jsonTbl.AccessType, effectivePreds, idxBoundTypes)
	ref := computeKeyRef(access, joinRefs[access], jsonTbl.Key, jsonTbl.AccessType, effectivePreds)

	scanNode := access.baseScan
	if scanNode == nil {
		scanNode = access.indexScan
	}
	hasScanFilter := (access.baseScan != nil && len(access.baseScan.FilterList) > 0) ||
		(access.indexScan != nil && len(access.indexScan.FilterList) > 0)
	rowsEst, filteredEst := estimateRowsAndFiltered(scanNode, jsonTbl.AccessType, hasScanFilter)

	var extras []string
	if access.indexScan != nil && access.baseScan == nil {
		extras = append(extras, "Using index")
	}
	if hasScanFilter || (isFirstInBlock && blockHasFilter) {
		if jsonTbl.AccessType != "const" || (isFirstInBlock && blockHasFilter) {
			extras = append(extras, "Using where")
		}
	}
	if isFirstInBlock {
		if blockHasTemp {
			extras = append(extras, "Using temporary")
		}
		if blockHasSort {
			extras = append(extras, "Using filesort")
		}
	}
	if isInnerJoinTable && jsonTbl.AccessType == "ALL" {
		extras = append(extras, "Using join buffer (hash join)")
	}

	return ExplainTraditionalRow{
		ID:           int64Ptr(blockID),
		SelectType:   selectType,
		Table:        nonEmptyStringPtr(tblName),
		Partitions:   nil,
		Type:         nonEmptyStringPtr(jsonTbl.AccessType),
		PossibleKeys: nonEmptyStringPtr(possibleKeys),
		Key:          nonEmptyStringPtr(jsonTbl.Key),
		KeyLen:       nonEmptyStringPtr(keyLen),
		Ref:          nonEmptyStringPtr(ref),
		Rows:         rowsEst,
		Filtered:     filteredEst,
		Extra:        nonEmptyStringPtr(strings.Join(extras, "; ")),
	}, rowMetaFromAccess(access)
}

func (tb *traditionalPlanBuilder) applyDMLSelectTypes() {
	switch tb.builder.query.StmtType {
	case plan.Query_INSERT:
		if tb.insertTarget == "" {
			return
		}
		insertRow := ExplainTraditionalRow{
			ID:         int64Ptr(1),
			SelectType: "INSERT",
			Table:      stringPtr(tb.insertTarget),
			Type:       stringPtr("ALL"),
		}
		if len(tb.rows) == 1 && tb.rows[0].Table == nil {
			tb.rows[0] = insertRow
			tb.rowMetas[0] = traditionalRowMeta{isSynthetic: true}
			return
		}
		tb.rows = append([]ExplainTraditionalRow{insertRow}, tb.rows...)
		tb.rowMetas = append([]traditionalRowMeta{{isSynthetic: true}}, tb.rowMetas...)

	case plan.Query_UPDATE:
		tb.applyMutatingSelectType("UPDATE", tb.updateTargets)

	case plan.Query_DELETE:
		tb.applyMutatingSelectType("DELETE", tb.deleteTargets)
	}
}

func (tb *traditionalPlanBuilder) applyMutatingSelectType(label string, targets *dmlTargetSet) {
	matched := false
	for i := range tb.rows {
		meta := tb.rowMetas[i]
		if targets.matchesTier1(meta) {
			tb.rows[i].SelectType = label
			matched = true
			continue
		}
		// Tier 2 physical identity fallback applies to top-level DML rows
		// (id == 1) so subqueries reading the same table keep SUBQUERY/DERIVED.
		if tb.rows[i].ID != nil && *tb.rows[i].ID == 1 && targets.matchesTier2(meta) {
			tb.rows[i].SelectType = label
			matched = true
		}
	}
	if !matched && targets.empty() && len(tb.rows) == 1 && !tb.rowMetas[0].isSynthetic && tb.rows[0].Table != nil {
		tb.rows[0].SelectType = label
	}
}

func noTablesUsedRow(id int64, selectType string) ExplainTraditionalRow {
	return ExplainTraditionalRow{
		ID:         int64Ptr(id),
		SelectType: selectType,
		Extra:      stringPtr("No tables used"),
	}
}

func formatJoinColRef(scan *plan.Node, col *plan.ColRef) string {
	if col == nil {
		return ""
	}
	colName := resolveScanColName(scan, col)
	if colName == "" {
		return ""
	}
	if scan == nil {
		return colName
	}
	tbl := sqlJSONBoundTableAlias(scan)
	if tbl == "" {
		tbl = sqlJSONUnqualifiedTableName(scan)
	}
	if tbl == "" {
		return colName
	}
	db := ""
	if scan.ObjRef != nil && scan.ObjRef.SchemaName != "" {
		db = scan.ObjRef.SchemaName
	} else if scan.TableDef != nil && scan.TableDef.DbName != "" {
		db = scan.TableDef.DbName
	}
	if db != "" {
		return db + "." + tbl + "." + colName
	}
	return tbl + "." + colName
}

// inspectIndexKeyBoundParts examines predicates directly on an index scan's
// physical key column (__mo_index_idx_col) to recover the bound logical prefix
// parts and their expression types, even when the base scan was eliminated.
func inspectIndexKeyBoundParts(idxScan *plan.Node, keyCols []string) (map[string]sqlJSONPredicateKind, []plan.Type) {
	preds := make(map[string]sqlJSONPredicateKind)
	boundTypes := make([]plan.Type, len(keyCols))
	if idxScan == nil || len(keyCols) == 0 {
		return preds, boundTypes
	}

	recordPart := func(idx int, kind sqlJSONPredicateKind, typ plan.Type) {
		if idx < 0 || idx >= len(keyCols) {
			return
		}
		lower := strings.ToLower(keyCols[idx])
		preds[lower] = mergePredicateKind(preds[lower], kind)
		if boundTypes[idx].Id == 0 && typ.Id != 0 {
			boundTypes[idx] = typ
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
		switch name {
		case "and":
			for _, arg := range fn.Args {
				visit(arg)
			}
		case "or":
			if len(fn.Args) > 0 {
				allIdx := true
				for _, arg := range fn.Args {
					if k, _ := inspectIndexKeyExpr(idxScan, arg, idxScan.IndexScanInfo); k == predNone {
						allIdx = false
						break
					}
				}
				if allIdx {
					recordPart(0, predRange, plan.Type{})
				}
			}
		case "=":
			if len(fn.Args) != 2 {
				return
			}
			var valExpr *plan.Expr
			if isIndexKeyColExpr(idxScan, fn.Args[0]) && function.IsRuntimeConstant(fn.Args[1]) {
				valExpr = fn.Args[1]
			} else if isIndexKeyColExpr(idxScan, fn.Args[1]) && function.IsRuntimeConstant(fn.Args[0]) {
				valExpr = fn.Args[0]
			} else if partIdx, typ, ok := extractSerialExtractPart(idxScan, fn.Args[0]); ok && function.IsRuntimeConstant(fn.Args[1]) {
				recordPart(partIdx, predEq, typ)
				return
			} else if partIdx, typ, ok := extractSerialExtractPart(idxScan, fn.Args[1]); ok && function.IsRuntimeConstant(fn.Args[0]) {
				recordPart(partIdx, predEq, typ)
				return
			} else {
				return
			}
			if serialArgs := unwrapSerialArgs(valExpr); len(serialArgs) > 0 {
				for i, arg := range serialArgs {
					if i >= len(keyCols) {
						break
					}
					recordPart(i, predEq, arg.Typ)
				}
			} else {
				recordPart(0, predEq, valExpr.Typ)
			}
		case "prefix_eq":
			if len(fn.Args) != 2 || !isIndexKeyColExpr(idxScan, fn.Args[0]) || !function.IsRuntimeConstant(fn.Args[1]) {
				return
			}
			if serialArgs := unwrapSerialArgs(fn.Args[1]); len(serialArgs) > 0 {
				for i, arg := range serialArgs {
					if i >= len(keyCols) {
						break
					}
					recordPart(i, predEq, arg.Typ)
				}
			} else {
				recordPart(0, predEq, fn.Args[1].Typ)
			}
		case "in", "prefix_in", "between", "prefix_between", "in_range", "prefix_in_range", "<", "<=", ">", ">=":
			if len(fn.Args) < 2 {
				return
			}
			var boundExpr *plan.Expr
			if isIndexKeyColExpr(idxScan, fn.Args[0]) && function.IsRuntimeConstant(fn.Args[1]) {
				boundExpr = fn.Args[1]
			} else if (name == "<" || name == "<=" || name == ">" || name == ">=") &&
				isIndexKeyColExpr(idxScan, fn.Args[1]) && function.IsRuntimeConstant(fn.Args[0]) {
				boundExpr = fn.Args[0]
			} else if partIdx, typ, ok := extractSerialExtractPart(idxScan, fn.Args[0]); ok && function.IsRuntimeConstant(fn.Args[1]) {
				recordPart(partIdx, predRange, typ)
				return
			} else {
				return
			}
			if serialArgs := unwrapSerialArgs(boundExpr); len(serialArgs) > 0 {
				for i, arg := range serialArgs {
					if i >= len(keyCols) {
						break
					}
					kind := predRange
					if i < len(serialArgs)-1 {
						kind = predEq
					}
					recordPart(i, kind, arg.Typ)
				}
			} else {
				recordPart(0, predRange, boundExpr.Typ)
			}
		}
	}

	for _, expr := range idxScan.FilterList {
		visit(expr)
	}
	for _, expr := range idxScan.BlockFilterList {
		visit(expr)
	}
	return preds, boundTypes
}

func unwrapSerialArgs(expr *plan.Expr) []*plan.Expr {
	if expr == nil {
		return nil
	}
	fn := expr.GetF()
	if fn == nil || fn.Func == nil {
		return nil
	}
	name := strings.ToLower(fn.Func.ObjName)
	if name == "serial" || name == "serial_full" {
		return fn.Args
	}
	return nil
}

func extractSerialExtractPart(idxScan *plan.Node, expr *plan.Expr) (int, plan.Type, bool) {
	if expr == nil {
		return 0, plan.Type{}, false
	}
	fn := expr.GetF()
	if fn == nil || fn.Func == nil || !strings.EqualFold(fn.Func.ObjName, "serial_extract") || len(fn.Args) < 2 {
		return 0, plan.Type{}, false
	}
	if !isIndexKeyColExpr(idxScan, fn.Args[0]) {
		return 0, plan.Type{}, false
	}
	lit := fn.Args[1].GetLit()
	if lit == nil {
		return 0, plan.Type{}, false
	}
	var partIdx int
	switch v := lit.Value.(type) {
	case *plan.Literal_I64Val:
		partIdx = int(v.I64Val)
	case *plan.Literal_I32Val:
		partIdx = int(v.I32Val)
	default:
		return 0, plan.Type{}, false
	}
	if partIdx < 0 {
		return 0, plan.Type{}, false
	}
	typ := expr.Typ
	if typ.Id == 0 && len(fn.Args) >= 3 {
		typ = fn.Args[2].Typ
	}
	return partIdx, typ, true
}

func decodeExplainIndexKeyColDefs(tableDef *plan.TableDef) map[string]*plan.ColDef {
	if tableDef == nil || len(tableDef.Props) == 0 {
		return nil
	}
	for _, prop := range tableDef.Props {
		if prop == nil || prop.Key != explainIndexKeyColsPropKey || prop.Value == "" {
			continue
		}
		var metas []explainIndexKeyColMeta
		if err := json.Unmarshal([]byte(prop.Value), &metas); err != nil || len(metas) == 0 {
			continue
		}
		out := make(map[string]*plan.ColDef, len(metas))
		for _, m := range metas {
			if m.Name == "" {
				continue
			}
			out[strings.ToLower(m.Name)] = &plan.ColDef{
				Name:    m.Name,
				NotNull: m.NotNull,
				Typ: plan.Type{
					Id:          m.TypeId,
					Width:       m.Width,
					Scale:       m.Scale,
					NotNullable: m.NotNull,
				},
			}
		}
		return out
	}
	return nil
}

func collectSerialExtractPartTypes(query *plan.Query, idxScan *plan.Node) map[int]plan.Type {
	if query == nil || idxScan == nil {
		return nil
	}
	out := make(map[int]plan.Type)
	isDirectParent := func(node *plan.Node) bool {
		for _, childID := range node.Children {
			if childID == idxScan.NodeId {
				return true
			}
		}
		return false
	}
	exprTargetsIdxScan := func(node *plan.Node, arg *plan.Expr) bool {
		col := arg.GetCol()
		if col == nil {
			return false
		}
		if nodeHasTag(idxScan, col.RelPos) {
			return true
		}
		return isDirectParent(node) && col.RelPos == 0 && isIndexKeyColExpr(idxScan, arg)
	}
	var visitExpr func(*plan.Node, *plan.Expr)
	visitExpr = func(owner *plan.Node, expr *plan.Expr) {
		if expr == nil {
			return
		}
		if fn := expr.GetF(); fn != nil && fn.Func != nil &&
			strings.EqualFold(fn.Func.ObjName, "serial_extract") && len(fn.Args) >= 2 &&
			exprTargetsIdxScan(owner, fn.Args[0]) {
			if partIdx, typ, ok := extractSerialExtractPart(idxScan, expr); ok && typ.Id != 0 {
				if _, exists := out[partIdx]; !exists {
					out[partIdx] = typ
				}
			}
		}
		if fn := expr.GetF(); fn != nil {
			for _, arg := range fn.Args {
				visitExpr(owner, arg)
			}
		}
	}
	for _, node := range query.Nodes {
		if node == nil {
			continue
		}
		for _, expr := range node.ProjectList {
			visitExpr(node, expr)
		}
		for _, expr := range node.FilterList {
			visitExpr(node, expr)
		}
		for _, expr := range node.GroupBy {
			visitExpr(node, expr)
		}
		for _, ob := range node.OrderBy {
			if ob != nil {
				visitExpr(node, ob.Expr)
			}
		}
	}
	return out
}

func resolveKeyColDefs(
	query *plan.Query,
	access *sqlJSONTableAccess,
	chosenKey string,
	keyCols []string,
	boundTypes []plan.Type,
) map[string]*plan.ColDef {
	colByName := make(map[string]*plan.ColDef, len(keyCols))
	if access.baseScan != nil && access.baseScan.TableDef != nil {
		for _, col := range access.baseScan.TableDef.Cols {
			if col != nil && col.Name != "" {
				colByName[strings.ToLower(col.Name)] = col
			}
		}
		return colByName
	}

	if chosenKey == "PRIMARY" || access.indexScan == nil {
		return colByName
	}

	// Priority 1 (covering index): owning planner logical key metadata attached
	// onto the cloned index TableDef.
	for k, col := range decodeExplainIndexKeyColDefs(access.indexScan.TableDef) {
		colByName[k] = col
	}

	// Priority 2: serial_extract expressions referencing the covering scan carry
	// the exact declared logical Type for each extracted part.
	if len(colByName) < len(keyCols) {
		extracted := collectSerialExtractPartTypes(query, access.indexScan)
		for i, name := range keyCols {
			lower := strings.ToLower(name)
			if _, exists := colByName[lower]; exists {
				continue
			}
			if typ, ok := extracted[i]; ok && typ.Id != 0 {
				colByName[lower] = &plan.ColDef{
					Name:    name,
					NotNull: typ.NotNullable,
					Typ:     typ,
				}
			}
		}
	}

	// Priority 3: single-part unique index stores the logical column's exact
	// SQL type/width directly in __mo_index_idx_col (Cols[0]).
	if len(colByName) == 0 && len(keyCols) == 1 && len(access.indexScan.IndexScanInfo.Parts) == 1 &&
		access.indexScan.TableDef != nil && len(access.indexScan.TableDef.Cols) > 0 && access.indexScan.TableDef.Cols[0] != nil {
		col := access.indexScan.TableDef.Cols[0]
		if col.Typ.Id != 0 && !(types.T(col.Typ.Id) == types.T_varchar && col.Typ.Width == types.MaxVarcharLen) {
			colByName[strings.ToLower(keyCols[0])] = col
		}
	}

	// Priority 4: bound literal/expression types from serial/serial_full filters
	// for synthetic multi-part index-only plans without TableDef props.
	for i, name := range keyCols {
		lower := strings.ToLower(name)
		if _, exists := colByName[lower]; exists {
			continue
		}
		if i < len(boundTypes) && boundTypes[i].Id != 0 {
			colByName[lower] = &plan.ColDef{
				Name:    name,
				NotNull: boundTypes[i].NotNullable,
				Typ:     boundTypes[i],
			}
		}
	}
	return colByName
}

func computeKeyLen(
	query *plan.Query,
	access *sqlJSONTableAccess,
	chosenKey string,
	accessType string,
	effectivePreds map[string]sqlJSONPredicateKind,
	boundTypes []plan.Type,
) string {
	if access == nil || chosenKey == "" || accessType == "" || accessType == "ALL" {
		return ""
	}
	var keyCols []string
	if chosenKey == "PRIMARY" {
		if access.baseScan != nil {
			keyCols, _ = primaryKeyColumns(access.baseScan.TableDef)
		}
	} else if access.indexScan != nil && access.indexScan.IndexScanInfo.IsIndexScan {
		keyCols = logicalIndexParts(access.indexScan.IndexScanInfo.Parts)
	}
	if len(keyCols) == 0 {
		return ""
	}

	colByName := resolveKeyColDefs(query, access, chosenKey, keyCols, boundTypes)
	if len(colByName) == 0 {
		return ""
	}

	usedCount := usedKeyPrefixCount(keyCols, accessType, effectivePreds, access.joinKeyCols)
	if usedCount == 0 {
		usedCount = len(keyCols)
	}
	total := 0
	for i := 0; i < usedCount && i < len(keyCols); i++ {
		col := colByName[strings.ToLower(keyCols[i])]
		if col == nil {
			return ""
		}
		total += estimateColKeyBytes(col)
	}
	if total <= 0 {
		return ""
	}
	return strconv.Itoa(total)
}

func usedKeyPrefixCount(
	keyCols []string,
	accessType string,
	effectivePreds map[string]sqlJSONPredicateKind,
	joinKeyCols map[string]struct{},
) int {
	if len(keyCols) == 0 {
		return 0
	}
	if accessType == "const" || accessType == "eq_ref" || accessType == "index" {
		return len(keyCols)
	}
	count := 0
	for _, col := range keyCols {
		lower := strings.ToLower(col)
		kind := effectivePreds[lower]
		_, inJoin := joinKeyCols[lower]
		if kind == predEq || inJoin {
			count++
			continue
		}
		if kind == predRange {
			count++
			break
		}
		break
	}
	if count == 0 {
		return 1
	}
	return count
}

func estimateColKeyBytes(col *plan.ColDef) int {
	if col == nil {
		return 0
	}
	var size int
	switch types.T(col.Typ.Id) {
	case types.T_bool, types.T_int8, types.T_uint8, types.T_enum:
		size = 1
	case types.T_int16, types.T_uint16, types.T_year:
		size = 2
	case types.T_int32, types.T_uint32, types.T_float32, types.T_date:
		size = 4
	case types.T_int64, types.T_uint64, types.T_float64,
		types.T_datetime, types.T_timestamp, types.T_time,
		types.T_decimal64:
		size = 8
	case types.T_decimal128, types.T_uuid:
		size = 16
	case types.T_char:
		w := int(col.Typ.Width)
		if w <= 0 || w > 1024 {
			w = 255
		}
		size = w * 4
	case types.T_varchar:
		w := int(col.Typ.Width)
		if w <= 0 || w > 1024 {
			w = 255
		}
		size = w*4 + 2
	case types.T_binary:
		w := int(col.Typ.Width)
		if w <= 0 || w > 1024 {
			w = 255
		}
		size = w
	case types.T_varbinary:
		w := int(col.Typ.Width)
		if w <= 0 || w > 1024 {
			w = 255
		}
		size = w + 2
	default:
		size = 8
	}
	if !col.NotNull && !col.Typ.NotNullable {
		size++
	}
	return size
}

func computeKeyRef(
	access *sqlJSONTableAccess,
	refsInfo *joinAccessRefs,
	chosenKey string,
	accessType string,
	effectivePreds map[string]sqlJSONPredicateKind,
) string {
	if access == nil || chosenKey == "" {
		return ""
	}
	if accessType != "const" && accessType != "eq_ref" && accessType != "ref" {
		return ""
	}

	var keyCols []string
	if chosenKey == "PRIMARY" && access.baseScan != nil {
		keyCols, _ = primaryKeyColumns(access.baseScan.TableDef)
	} else if access.indexScan != nil && access.indexScan.IndexScanInfo.IsIndexScan {
		keyCols = logicalIndexParts(access.indexScan.IndexScanInfo.Parts)
	}
	if len(keyCols) == 0 {
		if accessType == "const" {
			return "const"
		}
		if refsInfo != nil && refsInfo.idxRef != "" {
			return refsInfo.idxRef
		}
		return "const"
	}

	refs := make([]string, 0, len(keyCols))
	for _, col := range keyCols {
		lower := strings.ToLower(col)
		if effectivePreds[lower] == predEq {
			refs = append(refs, "const")
			continue
		}
		if _, inJoin := access.joinKeyCols[lower]; inJoin {
			if refsInfo != nil && refsInfo.keyRefs[lower] != "" {
				refs = append(refs, refsInfo.keyRefs[lower])
			} else {
				refs = append(refs, "func")
			}
			continue
		}
		break
	}
	if len(refs) == 0 {
		if access.joinIdxKey && refsInfo != nil && refsInfo.idxRef != "" {
			return refsInfo.idxRef
		}
		if accessType == "const" || !access.drivenByJoin {
			return "const"
		}
		return "func"
	}
	return strings.Join(refs, ",")
}

func estimateRowsAndFiltered(node *plan.Node, accessType string, hasFilter bool) (*int64, *float64) {
	if node == nil || node.Stats == nil {
		return int64Ptr(1), float64Ptr(100.0)
	}
	tableCnt := node.Stats.TableCnt
	outcnt := node.Stats.Outcnt
	if math.IsNaN(tableCnt) || math.IsInf(tableCnt, 0) || tableCnt < 0 {
		tableCnt = 0
	}
	if math.IsNaN(outcnt) || math.IsInf(outcnt, 0) || outcnt < 0 {
		outcnt = 0
	}

	var examined float64
	switch accessType {
	case "const", "eq_ref":
		examined = 1
	case "ALL":
		if tableCnt > 0 {
			examined = tableCnt
		} else {
			examined = outcnt
		}
	default:
		if outcnt > 0 {
			examined = outcnt
		} else {
			examined = tableCnt
		}
	}
	var rows int64
	rounded := math.Round(examined)
	if rounded >= float64(math.MaxInt64) {
		rows = math.MaxInt64
	} else {
		rows = int64(rounded)
	}
	if rows < 1 {
		rows = 1
	}

	filtered := 100.0
	if hasFilter && accessType == "ALL" && tableCnt > 0 && outcnt <= tableCnt {
		pct := (outcnt / tableCnt) * 100.0
		if pct < 0 {
			pct = 0
		}
		if pct > 100 {
			pct = 100
		}
		filtered = math.Round(pct*100) / 100
	}
	return int64Ptr(rows), float64Ptr(filtered)
}

func formatTraditionalLines(rows []ExplainTraditionalRow) []string {
	lines := make([]string, 0, len(rows))
	for _, row := range rows {
		vals := row.ToValues()
		parts := make([]string, len(vals))
		for i, v := range vals {
			switch val := v.(type) {
			case nil:
				parts[i] = "NULL"
			case int64:
				parts[i] = strconv.FormatInt(val, 10)
			case float64:
				parts[i] = strconv.FormatFloat(val, 'f', 2, 64)
			case string:
				parts[i] = val
			}
		}
		lines = append(lines, strings.Join(parts, "\t"))
	}
	return lines
}
