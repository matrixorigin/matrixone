// Copyright 2022 Matrix Origin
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
	"strings"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
)

func (builder *QueryBuilder) gatherLeavesForMessageFromTopToScan(nodeID int32, orderExpr *plan.Expr, singleConsumer func(int32) bool) (scanID int32, scanOrderExpr *plan.Expr, staticLimitSafe bool, shuffleJoins []int32) {
	if !singleConsumer(nodeID) {
		return -1, nil, false, nil
	}
	node := builder.qry.Nodes[nodeID]
	// These operators select their own input rows. An outer Top must only
	// prune rows after that selection has taken place.
	if node.Limit != nil || node.Offset != nil || node.SampleFunc != nil {
		return -1, nil, false, nil
	}
	switch node.NodeType {
	case plan.Node_PROJECT:
		if len(node.Children) != 1 || len(node.BindingTags) == 0 {
			return -1, nil, false, nil
		}
		orderCol := orderExpr.GetCol()
		if orderCol == nil || orderCol.RelPos != node.BindingTags[0] || orderCol.ColPos < 0 || int(orderCol.ColPos) >= len(node.ProjectList) {
			return -1, nil, false, nil
		}
		projectedExpr := node.ProjectList[orderCol.ColPos]
		if projectedExpr.GetCol() == nil {
			return -1, nil, false, nil
		}
		scanID, scanOrderExpr, staticLimitSafe, shuffleJoins = builder.gatherLeavesForMessageFromTopToScan(node.Children[0], projectedExpr, singleConsumer)
		return scanID, scanOrderExpr, staticLimitSafe && preservesOrderedCandidates(node), shuffleJoins
	case plan.Node_JOIN:
		if node.JoinType == plan.Node_INNER || node.JoinType == plan.Node_SEMI {
			// for now, only support inner join and semi join.
			// for left join, top operator can directly push down over this
			scanID, scanOrderExpr, _, shuffleJoins = builder.gatherLeavesForMessageFromTopToScan(node.Children[0], orderExpr, singleConsumer)
			if scanID == -1 {
				return -1, nil, false, nil
			}
			if node.Stats.HashmapStats.Shuffle {
				shuffleJoins = append(shuffleJoins, nodeID)
			}
			return scanID, scanOrderExpr, false, shuffleJoins
		}
	case plan.Node_FILTER:
		scanID, scanOrderExpr, _, shuffleJoins = builder.gatherLeavesForMessageFromTopToScan(node.Children[0], orderExpr, singleConsumer)
		return scanID, scanOrderExpr, false, shuffleJoins
	case plan.Node_TABLE_SCAN:
		return nodeID, DeepCopyExpr(orderExpr), true, nil
	}
	return -1, nil, false, nil
}

// send message from top to scan. if block node(like group or window), no need to send this message
func (builder *QueryBuilder) handleMessageFromTopToScan(nodeID int32) {
	if builder.optimizerHints != nil && builder.optimizerHints.sendMessageFromTopToScan != 0 {
		return
	}
	builder.attachTopScanMessages(nodeID, builder.singleConsumerCheck(nodeID))
}

func (builder *QueryBuilder) attachTopScanMessages(nodeID int32, singleConsumer func(int32) bool) {
	node := builder.qry.Nodes[nodeID]
	if len(node.Children) > 0 {
		for _, child := range node.Children {
			builder.attachTopScanMessages(child, singleConsumer)
		}
	}
	if node.NodeType != plan.Node_SORT {
		return
	}
	if node.Limit == nil {
		return
	}
	if len(node.OrderBy) == 0 {
		return
	}
	orderByCol := node.OrderBy[0].Expr.GetCol()
	if orderByCol == nil {
		return
	}
	scanID, scanOrderExpr, staticLimitSafe, shuffleJoins := builder.gatherLeavesForMessageFromTopToScan(node.Children[0], node.OrderBy[0].Expr, singleConsumer)
	if scanID == -1 || scanOrderExpr == nil {
		return
	}
	// Dynamic bounds require compatible SQL and zonemap comparators. JSON
	// uses semantic order rather than byte order; geometry has no zonemap
	// comparator. Neither single-key nor multi-key Top can prune these types.
	if typ := types.T(scanOrderExpr.Typ.Id); typ == types.T_json || typ == types.T_geometry || typ == types.T_geometry32 {
		return
	}
	// Zonemaps do not describe NULL ordering. Do not extend dynamic pruning to
	// nullable leading keys when there are secondary-key winners to preserve.
	if len(node.OrderBy) > 1 && !scanOrderExpr.Typ.NotNullable {
		return
	}
	if !encodedOrderMatchesSQLOrder(scanOrderExpr) {
		return
	}
	scanOrderByCol := scanOrderExpr.GetCol()
	if scanOrderByCol == nil {
		return
	}
	scanNode := builder.qry.Nodes[scanID]
	// Readers resolve qualified names by their last component. A literal dot
	// in the column name is ambiguous; keep the full scan in that case.
	colPos := int(scanOrderByCol.ColPos)
	if def := scanNode.TableDef; def != nil && colPos >= 0 && colPos < len(def.Cols) &&
		strings.Contains(def.Cols[colPos].Name, ".") {
		return
	}
	if !builder.regularIndexScanAllowedByOrderHints(scanNode) {
		return
	}
	if len(scanNode.OrderBy) != 0 {
		return
	}
	scanOrderBy := DeepCopyOrderBySpec(node.OrderBy[0])
	scanOrderBy.Expr = scanOrderExpr
	// A leading-key block order is not a complete multi-key row order: retain
	// the original Top comparator and never install a static reader limit.
	bound := blockTopLimit(node.Limit, node.Offset)
	eligibleOrderedLimit := !builder.isForUpdate && len(node.OrderBy) == 1 && staticLimitSafe && node.RankOption == nil && bound != nil
	enableOrderedLimit := eligibleOrderedLimit && packedOrderMatchesColumn(scanOrderBy, scanOrderExpr.Typ) &&
		canPushPrimaryKeyOrderedLimit(scanNode, scanOrderByCol)
	if len(node.OrderBy) == 1 && canUseRegularIndexHiddenSortKey(scanNode, scanOrderByCol) {
		if eligibleOrderedLimit && node.Offset == nil {
			enableOrderedLimit = canPushRegularIndexOrderedLimit(scanNode)
			if !enableOrderedLimit {
				enableOrderedLimit = builder.rewriteRegularIndexCursorRangeFilter(scanNode)
			}
		}
		orderByName := orderByCol.Name
		hiddenKeyExpr := GetColExpr(scanNode.TableDef.Cols[0].Typ, scanNode.BindingTags[0], 0)
		hiddenKeyExpr.GetCol().Name = orderByName
		node.OrderBy[0].Expr = hiddenKeyExpr
		scanOrderByCol = hiddenKeyExpr.GetCol()

		scanHiddenKeyExpr := GetColExpr(scanNode.TableDef.Cols[0].Typ, scanNode.BindingTags[0], 0)
		scanHiddenKeyExpr.GetCol().Name = scanNode.TableDef.Cols[0].Name
		scanOrderBy = &plan.OrderBySpec{
			Expr: scanHiddenKeyExpr,
			Flag: node.OrderBy[0].Flag,
		}
	}
	if scanOrderByCol.RelPos != scanNode.BindingTags[0] {
		return
	}
	for _, joinID := range shuffleJoins {
		joinNode := builder.qry.Nodes[joinID]
		joinNode.Stats.HashmapStats.Shuffle = false
		joinNode.RuntimeFilterProbeList = nil
		joinNode.RuntimeFilterBuildList = nil
	}

	msgTag := builder.genNewMsgTag()
	msgHeader := plan.MsgHeader{MsgTag: msgTag, MsgType: int32(message.MsgTopValue)}
	node.SendMsgList = append(node.SendMsgList, msgHeader)
	scanNode.RecvMsgList = append(scanNode.RecvMsgList, msgHeader)
	scanNode.OrderBy = append(scanNode.OrderBy, scanOrderBy)
	if enableOrderedLimit {
		builder.applyRegularIndexOrderedLimitParam(scanNode, scanOrderBy, bound)
	}
}

func (builder *QueryBuilder) handleHashMapMessages(nodeID int32) {
	node := builder.qry.Nodes[nodeID]
	if len(node.Children) > 0 {
		for _, child := range node.Children {
			builder.handleHashMapMessages(child)
		}
	}
	if node.NodeType != plan.Node_JOIN {
		return
	}
	//index join and non equal join don't need to send hashmap
	if node.JoinType == plan.Node_INDEX {
		return
	}

	msgTag := builder.genNewMsgTag()
	node.SendMsgList = append(node.SendMsgList, plan.MsgHeader{
		MsgTag:  msgTag,
		MsgType: int32(message.MsgJoinMap),
	})
}

func (builder *QueryBuilder) handleMessages(nodeID int32) {
	builder.handleMessageFromTopToScan(nodeID)
	builder.handleHashMapMessages(nodeID)
}
