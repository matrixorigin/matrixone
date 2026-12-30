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

package compile

import (
	"context"
	"math"
	"strconv"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae"
)

type publishedViewExecution struct {
	plan         *plan.Plan
	requirements []plan2.PublishedViewBindingRequirement
	txnID        string
	snapshot     timestamp.Timestamp
	compiled     bool
	ready        bool
	started      bool
	streams      plan2.PublishedViewStreams
}

// SetAuthorizedPublishedViewExecution is a coordinator-only handoff. Call it
// once, after statement and per-occurrence authorization, before Compile.
// txnID and snapshot must be captured at binding (D), not re-read at handoff.
// Nothing in this method grants privileges or is serialized to the worker.
func (c *Compile) SetAuthorizedPublishedViewExecution(bound *plan2.PublishedViewBindingPlan, txnID []byte, snapshot timestamp.Timestamp) error {
	ctx := c.proc.Ctx
	if bound == nil || bound.Plan.GetQuery() == nil || len(bound.Requirements) == 0 || len(txnID) == 0 || snapshot.IsEmpty() || c.pn != nil || c.publishedView != nil || c.isPrepare {
		return moerr.NewInternalError(ctx, "invalid published view execution handoff")
	}
	next := &publishedViewExecution{plan: bound.Plan, requirements: bound.Requirements, txnID: string(txnID), snapshot: snapshot}
	if err := next.checkTxn(ctx, c.proc.GetTxnOperator()); err != nil {
		return err
	}
	c.publishedView, c.disableRetry = next, true
	return nil
}

func (g *publishedViewExecution) checkTxn(ctx context.Context, txn client.TxnOperator) error {
	if g == nil {
		return nil
	}
	if txn == nil {
		return changedPublishedSource(ctx)
	}
	if err := disttae.CheckTxnIsValid(txn); err != nil {
		return err
	}
	return g.checkTxnMeta(ctx, txn.Txn())
}

func (g *publishedViewExecution) checkTxnMeta(ctx context.Context, meta txn.TxnMeta) error {
	if g != nil && (g.txnID != string(meta.ID) || !g.snapshot.Equal(meta.SnapshotTS)) {
		return changedPublishedSource(ctx)
	}
	return nil
}

type publishedViewFullScanSize struct {
	stats    *plan.Stats
	blockNum int32
}

// Size live, authorized scans for placement without re-entering the planner's
// name resolver or moving any predicates across the output stream. Estimates
// are advisory; keep the full sizes of refined scans until query placement
// can decide whether to use the refinements.
func (c *Compile) sizePublishedViewScans(q *plan.Query) ([]publishedViewFullScanSize, error) {
	g := c.publishedView
	if g == nil || len(g.streams.LiveScans) == 0 {
		return nil, nil
	}
	ctx := c.proc.Ctx
	tx := c.proc.GetTxnOperator()
	if err := g.checkTxn(ctx, tx); err != nil {
		return nil, err
	}
	var fullSizes []publishedViewFullScanSize
	for _, id := range g.streams.LiveScans {
		n := q.Nodes[id]
		def := n.TableDef
		key := statsinfo.StatsInfoKey{
			AccId: uint32(n.ObjRef.PubInfo.TenantId), DatabaseID: def.DbId, TableID: def.TblId,
			DbName: def.DbName, TableName: def.Name,
		}
		publisherCtx := defines.AttachAccountId(ctx, key.AccId)
		info := c.e.Stats(publisherCtx, key, false)
		if info == nil || info.BlockNumber <= 0 || !(info.TableCnt > 0) {
			continue
		}
		if n.Stats == nil {
			n.Stats = plan2.DefaultStats()
		}
		n.Stats.BlockNum = int32(min(info.BlockNumber, math.MaxInt32))
		n.Stats.Cost = info.TableCnt
		if blocks, ok := c.publishedViewObjectBlockEstimate(publisherCtx, tx, n, info); ok {
			fullSizes = append(fullSizes, publishedViewFullScanSize{stats: n.Stats, blockNum: n.Stats.BlockNum})
			n.Stats.BlockNum = blocks
		}
	}
	return fullSizes, ctx.Err()
}

func (c *Compile) compilePublishedViewConsumer(nodeID int32, nodes []*plan.Node) ([]*Scope, error) {
	if c.publishedView == nil {
		return nil, moerr.NewInternalError(c.proc.Ctx, "published view stream requires statement authorization")
	}
	wiring := c.publishedView.streams
	step, ok := wiring.LiveConsumers[nodeID]
	if !ok {
		return nil, moerr.NewInternalError(c.proc.Ctx, "unpaired published view stream")
	}
	sink := nodes[wiring.Producers[step]]
	producers, err := c.compilePlanScope(step, sink.Children[0], nodes)
	if err != nil {
		return nil, err
	}
	c.setAnalyzeCurrent(nil, int(nodeID))
	if c.singleLocalMerge(producers) && plainPublishedViewProjection(nodes[nodeID]) &&
		publishedViewProjectionChain(nodes, sink.Children[0], wiring) {
		scope := producers[0]
		if !scope.IsEnd && len(scope.PreScopes) > 0 && len(scope.RemoteReceivRegInfos) == 0 {
			// The nested consumer already owns a coordinator merge. Keep its
			// PreScopes and let the caller add this consumer's projection.
			return producers, nil
		}
	}
	// The first real Merge owns cancellation and joins its PreScopes even
	// when there is only one input.
	return []*Scope{c.newMergeScope(c.groupShuffleBucketsByCNIfNeeded(producers))}, nil
}

func publishedViewProjectionChain(nodes []*plan.Node, id int32, streams plan2.PublishedViewStreams) bool {
	for {
		n := nodes[id]
		if !plainPublishedViewProjection(n) {
			return false
		}
		switch n.NodeType {
		case plan.Node_PROJECT:
			if len(n.Children) != 1 || len(n.SourceStep) != 0 || n.ExtraOptions != "" {
				return false
			}
			id = n.Children[0]
		case plan.Node_SINK_SCAN:
			_, live := streams.LiveConsumers[id]
			return live
		default:
			return false
		}
	}
}

func plainPublishedViewProjection(n *plan.Node) bool {
	if n.Limit != nil || n.Offset != nil || n.RankOption != nil || len(n.OrderBy) != 0 ||
		len(n.FilterList) != 0 || len(n.BlockFilterList) != 0 || len(n.SendMsgList) != 0 || len(n.RecvMsgList) != 0 ||
		len(n.RuntimeFilterBuildList) != 0 || len(n.RuntimeFilterProbeList) != 0 {
		return false
	}
	for _, e := range n.ProjectList {
		if col := e.GetCol(); col == nil || col.RelPos != 0 || col.ColPos < 0 {
			return false
		}
	}
	return true
}

func checkedPublishedScan(n *plan.Node) bool {
	return n.GetNodeType() == plan.Node_TABLE_SCAN && n.GetObjRef().GetPubInfo() != nil && n.GetTableDef().GetTableType() == catalog.SystemOrdinaryRel
}

func changedPublishedSource(ctx context.Context) error {
	return moerr.NewTxnNeedRetryWithDefChanged(ctx)
}

func samePublishedTable(a, b *plan.TableDef) bool {
	return a != nil && b != nil && a.DbId == b.DbId && a.DbName == b.DbName && a.TblId == b.TblId && a.Name == b.Name &&
		a.LogicalId == b.LogicalId && a.Version == b.Version && a.TableType == b.TableType && a.IsTemporary == b.IsTemporary && a.Hidden == b.Hidden
}

func matchPublishedRelation(ctx context.Context, node *plan.Node, rel engine.Relation) (*plan.TableDef, error) {
	ref, expected := node.ObjRef, node.TableDef
	account, err := defines.GetAccountId(ctx)
	if err != nil {
		return nil, err
	}
	if rel == nil || uint32(ref.PubInfo.TenantId) != account || expected.DbId == 0 || expected.TblId == 0 ||
		ref.SchemaName != expected.DbName || ref.ObjName != expected.Name || uint64(ref.Obj) != expected.TblId ||
		rel.GetDBID(ctx) != expected.DbId || rel.GetTableID(ctx) != expected.TblId {
		return nil, changedPublishedSource(ctx)
	}
	actual := rel.GetTableDef(ctx)
	if !samePublishedTable(expected, actual) {
		return nil, changedPublishedSource(ctx)
	}
	return actual, nil
}

// The returned relation handle, not the canonical relation from the engine
// cache, is the object checked and used for ranges, tombstones and readers.
func (c *Compile) openCheckedPublishedSource(ctx context.Context, txn client.TxnOperator, node *plan.Node) (engine.Relation, engine.Database, *plan.TableDef, error) {
	current := c.proc.GetTxnOperator()
	if err := c.publishedView.checkTxn(ctx, current); err != nil {
		return nil, nil, nil, err
	}
	if !matchesPublishedScanSnapshot(node, current.Txn().SnapshotTS, txn.Txn().SnapshotTS) {
		return nil, nil, nil, changedPublishedSource(ctx)
	}
	db, err := c.e.Database(ctx, node.ObjRef.SchemaName, txn)
	if err != nil {
		return nil, nil, nil, err
	}
	if db.GetDatabaseId(ctx) != strconv.FormatUint(node.TableDef.DbId, 10) {
		return nil, nil, nil, changedPublishedSource(ctx)
	}
	rel, err := db.Relation(ctx, node.TableDef.Name, c.proc)
	if err != nil {
		return nil, nil, nil, err
	}
	rel = engine.NewRelationHandle(rel)
	def, err := matchPublishedRelation(ctx, node, rel)
	if err != nil {
		return nil, nil, nil, err
	}
	return rel, db, def, nil
}

func publishedScanSnapshot(node *plan.Node, current timestamp.Timestamp) timestamp.Timestamp {
	if requested := node.GetScanSnapshot().GetTS(); requested != nil && !requested.IsEmpty() && requested.Less(current) {
		return *requested
	}
	return current
}

func matchesPublishedScanSnapshot(node *plan.Node, current, actual timestamp.Timestamp) bool {
	return publishedScanSnapshot(node, current).Equal(actual)
}

// Historical explicit publications may coexist with checked current scans or
// with a different historical snapshot in the same query. Do not read or
// replace Process's shared historical clone: it can belong to another scan,
// and parallel readers must not write that shared slot.
func (c *Compile) publishedScanTxn(ctx context.Context, node *plan.Node) (client.TxnOperator, context.Context, error) {
	current := c.proc.GetTxnOperator()
	if err := c.publishedView.checkTxn(ctx, current); err != nil {
		return nil, nil, err
	}
	if err := disttae.CheckTxnIsValid(current); err != nil {
		return nil, nil, err
	}
	ts := current.Txn().SnapshotTS
	effective := publishedScanSnapshot(node, ts)
	if !effective.Equal(ts) {
		current = current.CloneSnapshotOp(effective)
		if err := disttae.CheckTxnIsValid(current); err != nil {
			return nil, nil, err
		}
	}
	return current, defines.AttachAccountId(ctx, uint32(node.ObjRef.PubInfo.TenantId)), nil
}

// Check the initialized source of every scan in the shipped fragment before
// serializing any ranges or tombstones. The receiver still checks the relation
// it actually opens; this checks the coordinator's wire inputs, not grants.
func (s *Scope) checkPublishedFragment(ctx context.Context, current timestamp.Timestamp) error {
	if ds := s.DataSource; ds != nil && checkedPublishedScan(ds.node) {
		if !ds.matchesPublishedScan(current) {
			return changedPublishedSource(ctx)
		}
	}
	for _, child := range s.PreScopes {
		if err := child.checkPublishedFragment(ctx, current); err != nil {
			return err
		}
	}
	return nil
}

// A checked scan uses the same publisher for its ranges and readers, even
// when a scope carries a separate runtime account hint.
func (s *Source) readerPublication() *plan.PubInfo {
	if publication := s.node.GetObjRef().GetPubInfo(); checkedPublishedScan(s.node) || s.AccountId == nil {
		return publication
	}
	return s.AccountId
}

func (s *Source) matchesPublishedScan(current timestamp.Timestamp) bool {
	return matchesPublishedScanSnapshot(s.node, current, s.Timestamp) && samePublishedTable(s.node.TableDef, s.TableDef)
}

func (s *Scope) checkedPublishedRangesSource(c *Compile) (engine.Relation, engine.Database, context.Context, error) {
	ds := s.DataSource
	ctx := defines.AttachAccountId(s.readerContext(c), uint32(ds.node.ObjRef.PubInfo.TenantId))
	current := c.proc.GetTxnOperator()
	if err := c.publishedView.checkTxn(ctx, current); err != nil {
		return nil, nil, nil, err
	}
	if err := disttae.CheckTxnIsValid(current); err != nil {
		return nil, nil, nil, err
	}
	if !ds.matchesPublishedScan(current.Txn().SnapshotTS) {
		return nil, nil, nil, changedPublishedSource(ctx)
	}
	if !s.IsRemote {
		// Source.Rel belongs to the effective snapshot checked at init.
		// Do not reset it or acquire another snapshot clone for this reader.
		_, err := matchPublishedRelation(ctx, ds.node, ds.Rel)
		return ds.Rel, nil, ctx, err
	}
	txn, ctx, err := c.publishedScanTxn(ctx, ds.node)
	if err != nil {
		return nil, nil, nil, err
	}
	rel, db, def, err := c.openCheckedPublishedSource(ctx, txn, ds.node)
	if err != nil {
		return nil, nil, nil, err
	}
	ds.TableDef = def
	return rel, db, ctx, nil
}
