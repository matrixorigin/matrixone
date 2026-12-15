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
	"bytes"
	"context"
	"errors"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/gogo/protobuf/proto"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	indexplugin "github.com/matrixorigin/matrixone/pkg/indexplugin"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	lockpb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/external"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/lockop"
	"github.com/matrixorigin/matrixone/pkg/sql/crt"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

const loadUniqueIndexPromotionMinBytes = float64(1 << 30)

type loadUniqueIndexPromotionPhase uint8

const (
	loadUniqueIndexPromotionDisabled loadUniqueIndexPromotionPhase = iota
	loadUniqueIndexPromotionEligible
	loadUniqueIndexPromotionAcquiring
	loadUniqueIndexPromotionFenced
)

// loadUniqueIndexPromotionTarget keeps both identities involved in promotion:
// rowTarget is the exact canonical LockOp target that a later physical compile
// may omit, while tablePKType is the authoritative hidden-table primary-key
// type used for the full-domain lock.
type loadUniqueIndexPromotionTarget struct {
	rowTarget   *plan.LockTarget
	tablePKType plan.Type
}

// loadUniqueIndexPromotionState is owned by the root Compile for one Run. Retry
// compiles borrow the pointer only while the root remains alive. Run and retry
// compilation are coordinator-serialized, so no independent mutex is needed.
type loadUniqueIndexPromotionState struct {
	phase       loadUniqueIndexPromotionPhase
	logicalPlan *plan.Plan
	targets     []loadUniqueIndexPromotionTarget

	txnID                   []byte
	firstPhysicalGeneration uint64
	frontier                timestamp.Timestamp
	installedSnapshot       timestamp.Timestamp

	rangeScanSeen bool
	ranges        *loadPromotionCSVRange
}

// loadPromotionCSVRange binds the external proof to the authorized LOAD
// source. Createsql is the fixed source configuration used by getExternParam
// to reconstruct the S3 options and NULLIF rules in both compilations.
type loadPromotionCSVRange struct {
	source loadPromotionCSVSource
	proof  *external.StrictCSVRangeProof
}

type loadPromotionCSVSource struct {
	nodeID        int32
	createsql     string
	filePath      string
	account, role string
	strictSQLMode bool
}

func (s *loadUniqueIndexPromotionState) disable() {
	if s == nil {
		return
	}
	s.phase = loadUniqueIndexPromotionDisabled
	s.txnID = nil
	s.ranges = nil
	s.frontier = timestamp.Timestamp{}
	s.installedSnapshot = timestamp.Timestamp{}
}

func (s *loadUniqueIndexPromotionState) clear() {
	if s == nil {
		return
	}
	for i := range s.targets {
		s.targets[i].rowTarget = nil
	}
	s.targets = nil
	s.logicalPlan = nil
	s.disable()
}

func (c *Compile) discardLoadPromotionRanges() {
	if c.loadUniqueIndexPromotionOwner {
		c.loadUniqueIndexPromotion.ranges = nil
	}
	c.loadPromotionRangeRetry = nil
}

// Only the Eligible to Fenced transition in maybePromoteLoadUniqueIndexes
// can authorize a transfer, and Run builds the first retry after accepting it.
func (c *Compile) takeLoadPromotionRanges() *loadPromotionCSVRange {
	state := c.loadUniqueIndexPromotion
	if state == nil || !c.loadUniqueIndexPromotionOwner {
		return nil
	}
	ranges := state.ranges
	state.ranges = nil
	if state.phase != loadUniqueIndexPromotionFenced ||
		state.firstPhysicalGeneration != 0 || c.executionGeneration != 1 ||
		state.logicalPlan != c.pn {
		return nil
	}
	return ranges
}

func (c *Compile) clearLoadUniqueIndexPromotion() {
	c.loadPromotionRangeRetry = nil
	if c.loadUniqueIndexPromotionOwner {
		c.loadUniqueIndexPromotion.clear()
	}
	c.loadUniqueIndexPromotion = nil
	c.loadUniqueIndexPromotionOwner = false
}

func (c *Compile) inheritLoadUniqueIndexPromotion(root *Compile) {
	c.loadUniqueIndexPromotion = root.loadUniqueIndexPromotion
	c.loadUniqueIndexPromotionOwner = false
}

// bindLoadUniqueIndexPromotionSnapshot gives the retried physical source
// generation the snapshot installed after the barrier. Ordinary retries keep
// the immutable logical-plan binding; only the exact completed local proof can
// authorize this narrow physical rebind.
func (c *Compile) bindLoadUniqueIndexPromotionSnapshot(runC *Compile, rebuildPlan bool) {
	state := c.loadUniqueIndexPromotion
	if rebuildPlan || state == nil || state.phase != loadUniqueIndexPromotionFenced ||
		runC == nil || runC.loadUniqueIndexPromotion != state ||
		state.logicalPlan != c.pn || !state.installedSnapshot.Greater(state.frontier) {
		return
	}
	runC.planSnapshotTS = state.installedSnapshot
	runC.hasPlanSnapshotTS = true
	runC.planGenerationReused = false
	runC.applyPlanSnapshot()
}

// readLoadFileOffsets optionally exchanges a proof with the other physical
// compilation. Both calls use the ordinary authorized param and planner.
func (c *Compile) readLoadFileOffsets(
	nodeID int32, node *plan.Node, param *tree.ExternParam, readers int,
	size int64, cols []*plan.ColDef, strictSQLMode bool,
) ([]int64, error) {
	state := c.loadUniqueIndexPromotion
	retry := c.loadPromotionRangeRetry
	c.loadPromotionRangeRetry = nil
	capture := state != nil && c.loadUniqueIndexPromotionOwner &&
		state.phase == loadUniqueIndexPromotionEligible && c.executionGeneration == 0
	if capture {
		if state.rangeScanSeen {
			state.ranges = nil
			capture = false
		}
		state.rangeScanSeen = true
	}
	if (capture || retry != nil) && state != nil && state.logicalPlan == c.pn &&
		loadPromotionCSVSourceEligible(param, readers) {
		nodes := c.pn.GetQuery().GetNodes()
		if nodeID >= 0 && int(nodeID) < len(nodes) &&
			nodes[nodeID].GetNodeType() == plan.Node_EXTERNAL_SCAN &&
			nodes[nodeID].GetTableDef().GetCreatesql() == node.TableDef.Createsql {
			session := c.proc.GetSessionInfo()
			source := loadPromotionCSVSource{
				nodeID: nodeID, createsql: node.TableDef.Createsql, filePath: param.Filepath,
				account: session.Account, role: session.Role, strictSQLMode: strictSQLMode,
			}
			if capture {
				offsets, proof, err := external.ReadFileOffsetWithProof(param, readers, size, cols, nil)
				if proof != nil {
					state.ranges = &loadPromotionCSVRange{source: source, proof: proof}
				}
				return offsets, err
			}
			if retry.proof != nil && source == retry.source && state.validateRetryProof(c) == nil {
				offsets, _, err := external.ReadFileOffsetWithProof(param, readers, size, cols, retry.proof)
				return offsets, err
			}
		}
	}
	return external.ReadFileOffset(param, readers, size, cols)
}

func loadPromotionCSVSourceEligible(param *tree.ExternParam, readers int) bool {
	if readers < 2 || !param.Strict || param.Format != tree.CSV ||
		param.ExternType != int32(plan.ExternType_LOAD) || param.ScanType != tree.S3 ||
		param.Local || param.StageFilepath != "" || param.StageName != "" ||
		plan2.LoadFilepathHasGlob(param) ||
		crt.GetCompressType(param.CompressType, param.Filepath) != tree.NOCOMPRESS {
		return false
	}
	s3 := param.S3Param
	// Keep ambient credentials, assumed roles, and implicit endpoint
	// resolution on the ordinary path.
	if s3 == nil || s3.Endpoint == "" || s3.Region == "" || s3.Bucket == "" ||
		s3.APIKey == "" || s3.APISecret == "" || s3.RoleArn != "" {
		return false
	}
	// Bind time may replace an originally globbed path with its only match.
	for i := 0; i+1 < len(param.Option); i += 2 {
		if strings.EqualFold(param.Option[i], "filepath") && strings.ContainsAny(param.Option[i+1], "*?[") {
			return false
		}
	}
	return true
}

// prepareLoadUniqueIndexPromotion performs only atomic positive admission. A
// failed or ambiguous check leaves the ordinary canonical row-lock plan intact.
func (c *Compile) prepareLoadUniqueIndexPromotion(pn *plan.Plan) {
	if c.loadUniqueIndexPromotion != nil || c.executionGeneration != 0 ||
		c.isInternal || c.isPrepare || c.planGenerationReused || c.disableRetry ||
		pn == nil || pn.GetIsPrepare() || !loadUniqueIndexPromotionTopLevelCandidate(pn) {
		return
	}
	txnOp := c.proc.GetTxnOperator()
	if !loadUniqueIndexPromotionTxnEligible(txnOp) ||
		client.LockWaitTimeoutFromTxn(txnOp) <= 0 {
		return
	}
	if _, ok := getLogtailReadBarrier(c.e); !ok {
		return
	}
	lockService := c.proc.GetLockService()
	if lockService == nil {
		return
	}
	maxRowLocks := float64(lockService.GetConfig().MaxLockRowCount)
	targets, ok := analyzeLoadUniqueIndexPromotionPlan(pn, maxRowLocks)
	if !ok {
		return
	}
	c.loadUniqueIndexPromotion = &loadUniqueIndexPromotionState{
		phase:       loadUniqueIndexPromotionEligible,
		logicalPlan: pn,
		targets:     targets,
	}
	c.loadUniqueIndexPromotionOwner = true
}

func loadUniqueIndexPromotionTopLevelCandidate(pn *plan.Plan) bool {
	qry := pn.GetQuery()
	// LoadWriteS3 selects an insert implementation and is not a lock-safety
	// property. In particular, the modern LOAD binder intentionally leaves it
	// unset. Promotion is instead admitted from the source, plan, transaction,
	// and lock-budget proofs below.
	return qry != nil && qry.StmtType == plan.Query_INSERT && qry.LoadTag &&
		!qry.HasForeignKeyAction && len(qry.DetectSqls) == 0
}

func loadUniqueIndexPromotionTxnEligible(txnOp client.TxnOperator) bool {
	if txnOp == nil {
		return false
	}
	meta := txnOp.Txn()
	opts := txnOp.TxnOptions()
	return len(meta.ID) > 0 && meta.Status == txn.TxnStatus_Active && !meta.Mirror &&
		meta.IsPessimistic() && meta.IsRCIsolation() &&
		opts.Autocommit && !opts.ByBegin
}

// getLogtailReadBarrier unwraps EntireEngine before capability admission.
// EntireEngine itself exposes a forwarding method even when its underlying
// engine lacks the optional capability, so a direct type assertion would
// acquire hidden locks before discovering an unsupported engine.
func getLogtailReadBarrier(eng engine.Engine) (engine.LogtailReadBarrier, bool) {
	for eng != nil {
		if entire, ok := eng.(*engine.EntireEngine); ok {
			if entire == nil || entire.Engine == nil {
				return nil, false
			}
			eng = entire.Engine
			continue
		}
		barrier, ok := eng.(engine.LogtailReadBarrier)
		return barrier, ok
	}
	return nil, false
}

func analyzeLoadUniqueIndexPromotionPlan(
	pn *plan.Plan,
	maxRowLocks float64,
) ([]loadUniqueIndexPromotionTarget, bool) {
	qry := pn.GetQuery()
	if !loadUniqueIndexPromotionTopLevelCandidate(pn) {
		return nil, false
	}

	reachable, ok := reachableLoadPlanNodes(qry)
	if !ok {
		return nil, false
	}
	var lockNode, updateNode *plan.Node
	var lockNodeID, updateNodeID, externalNodeID int32 = -1, -1, -1
	externalScans := 0
	for nodeID := range reachable {
		node := qry.Nodes[nodeID]
		switch node.NodeType {
		case plan.Node_LOCK_OP:
			if lockNode != nil {
				return nil, false
			}
			lockNode, lockNodeID = node, nodeID
		case plan.Node_MULTI_UPDATE:
			if updateNode != nil {
				return nil, false
			}
			updateNode, updateNodeID = node, nodeID
		case plan.Node_EXTERNAL_SCAN:
			if !loadEstimateEligible(node.Stats, maxRowLocks) ||
				!loadExternalSourceEligible(node) {
				return nil, false
			}
			externalScans++
			externalNodeID = nodeID
		}
	}
	if lockNode == nil || updateNode == nil || externalScans != 1 ||
		!loadUniqueIndexPromotionTopology(qry, updateNodeID, lockNodeID, externalNodeID) {
		return nil, false
	}

	base := lockNode.TableDef
	if !ordinaryLoadBaseTable(base, lockNode.LockTargets) {
		return nil, false
	}
	basePKType, ok := admittedLoadBasePKType(base)
	if !ok {
		return nil, false
	}

	baseTargets := 0
	rowTargetsByTable := make(map[uint64]*plan.LockTarget, len(lockNode.LockTargets))
	for _, target := range lockNode.LockTargets {
		if target == nil || target.TableId == 0 || target.ObjRef == nil ||
			target.Mode != lockpb.LockMode_Exclusive || target.HasPartitionCol {
			return nil, false
		}
		if target.TableId == base.TblId {
			if !target.LockTable || !planTypeEqual(target.PrimaryColTyp, basePKType) ||
				!objectRefMatchesTable(target.ObjRef, base) {
				return nil, false
			}
			baseTargets++
			continue
		}
		if target.LockTable {
			return nil, false
		}
		if _, exists := rowTargetsByTable[target.TableId]; exists {
			return nil, false
		}
		rowTargetsByTable[target.TableId] = target
	}
	if baseTargets != 1 {
		return nil, false
	}

	ctxByTable := make(map[uint64]*plan.UpdateCtx, len(updateNode.UpdateCtxList))
	ctxByName := make(map[string]*plan.UpdateCtx, len(updateNode.UpdateCtxList))
	for _, updateCtx := range updateNode.UpdateCtxList {
		if updateCtx == nil || updateCtx.ObjRef == nil || updateCtx.TableDef == nil ||
			updateCtx.TableDef.TblId == 0 || !objectRefMatchesTable(updateCtx.ObjRef, updateCtx.TableDef) {
			return nil, false
		}
		if _, exists := ctxByTable[updateCtx.TableDef.TblId]; exists {
			return nil, false
		}
		if _, exists := ctxByName[updateCtx.TableDef.Name]; exists {
			return nil, false
		}
		ctxByTable[updateCtx.TableDef.TblId] = updateCtx
		ctxByName[updateCtx.TableDef.Name] = updateCtx
	}
	baseUpdate, ok := ctxByTable[base.TblId]
	if !ok || baseUpdate.TableDef.Name != base.Name || len(ctxByTable) != len(base.Indexes)+1 {
		return nil, false
	}

	indexNames := make(map[string]struct{}, len(base.Indexes))
	promoted := make([]loadUniqueIndexPromotionTarget, 0, len(rowTargetsByTable))
	for _, indexDef := range base.Indexes {
		if indexDef == nil || !indexDef.TableExist || indexDef.IndexTableName == "" ||
			!admittedLoadIndexAlgorithm(indexDef) {
			return nil, false
		}
		if _, exists := indexNames[indexDef.IndexTableName]; exists {
			return nil, false
		}
		indexNames[indexDef.IndexTableName] = struct{}{}

		indexCtx := ctxByName[indexDef.IndexTableName]
		if indexCtx == nil || indexCtx.TableDef.TblId == base.TblId ||
			indexCtx.TableDef.TableType != catalog.SystemIndexRel {
			return nil, false
		}
		if !indexDef.Unique {
			if _, hasRowTarget := rowTargetsByTable[indexCtx.TableDef.TblId]; hasRowTarget {
				return nil, false
			}
			continue
		}
		if !catalog.IsUniqueIndexTable(indexCtx.TableDef.Name) {
			return nil, false
		}
		hiddenPKType, ok := physicalPrimaryKeyType(indexCtx.TableDef)
		if !ok || !admittedLoadTableLockPKType(hiddenPKType) {
			return nil, false
		}
		rowTarget, ok := rowTargetsByTable[indexCtx.TableDef.TblId]
		if !ok || !objectRefMatchesTable(rowTarget.ObjRef, indexCtx.TableDef) ||
			!planTypeEqual(rowTarget.PrimaryColTyp, hiddenPKType) {
			return nil, false
		}
		promoted = append(promoted, loadUniqueIndexPromotionTarget{
			rowTarget:   plan2.DeepCopyLockTarget(rowTarget),
			tablePKType: hiddenPKType,
		})
	}
	if len(promoted) == 0 || len(promoted) != len(rowTargetsByTable) {
		return nil, false
	}
	slices.SortFunc(promoted, func(a, b loadUniqueIndexPromotionTarget) int {
		if a.rowTarget.TableId < b.rowTarget.TableId {
			return -1
		}
		if a.rowTarget.TableId > b.rowTarget.TableId {
			return 1
		}
		return 0
	})
	return promoted, true
}

// Admit only the original single writer or the shared prepared-image LOAD.
// SourceStep is a step index, not a node ID. The extra executable branch must
// only validate the base PK; it must never supply the writer's partitions.
// reachableLoadPlanNodes has already validated all references and cycles.
func loadUniqueIndexPromotionTopology(qry *plan.Query, writer, lock, external int32) bool {
	if !planNodeDescendsFrom(qry.Nodes, lock, external) {
		return false
	}
	if len(qry.Steps) == 1 {
		return qry.Steps[0] == writer && planNodeDescendsFrom(qry.Nodes, writer, lock)
	}
	if len(qry.Steps) != 3 {
		return false
	}
	var source, validation int32 = -1, -1
	writerSteps := 0
	for step, root := range qry.Steps {
		switch qry.Nodes[root].NodeType {
		case plan.Node_SINK:
			if source >= 0 {
				return false
			}
			source = int32(step)
		case plan.Node_PROJECT:
			if validation >= 0 {
				return false
			}
			validation = root
		case plan.Node_MULTI_UPDATE:
			if root != writer {
				return false
			}
			writerSteps++
		default:
			return false
		}
	}
	if source < 0 || validation < 0 || writerSteps != 1 ||
		!planNodeDescendsFrom(qry.Nodes, qry.Steps[source], lock) {
		return false
	}
	// The shared image is prepared and locked once, from one external input.
	for id := qry.Steps[source]; ; {
		n := qry.Nodes[id]
		if id == external {
			if len(n.Children) != 0 {
				return false
			}
			break
		}
		switch n.NodeType {
		case plan.Node_SINK, plan.Node_PROJECT, plan.Node_PRE_INSERT, plan.Node_LOCK_OP:
		default:
			return false
		}
		if len(n.Children) != 1 {
			return false
		}
		id = n.Children[0]
	}
	sharedScan := func(n *plan.Node) bool {
		return n.NodeType == plan.Node_SINK_SCAN && n.SourceStep[0] == source
	}
	update := qry.Nodes[writer]
	if len(update.Children) != 1 {
		return false
	}
	writeInput := loadPromotionSkipProjects(qry.Nodes, update.Children[0])
	// Ordinary LOAD checks constraints after the shared image. ASSERT preserves
	// successful rows and has no alternate source or partitioning of its own.
	for writeInput.NodeType == plan.Node_ASSERT && len(writeInput.Children) == 1 {
		writeInput = loadPromotionSkipProjects(qry.Nodes, writeInput.Children[0])
	}
	if !sharedScan(writeInput) {
		return false
	}
	check := loadPromotionSkipProjects(qry.Nodes, validation)
	if check.NodeType != plan.Node_JOIN || check.JoinType != plan.Node_DEDUP ||
		check.OnDuplicateAction != plan.Node_FAIL || len(check.Children) != 2 {
		return false
	}
	// swapJoinChildren exchanges the physical inputs for RIGHT DEDUP while
	// retaining IsRightJoin. Resolve the logical roles before checking sources.
	target, input := check.Children[0], check.Children[1]
	if check.IsRightJoin {
		target, input = input, target
	}
	if !sharedScan(loadPromotionSkipProjects(qry.Nodes, input)) {
		return false
	}
	scan := loadPromotionSkipProjects(qry.Nodes, target)
	base := qry.Nodes[lock].TableDef
	return scan.NodeType == plan.Node_TABLE_SCAN && len(scan.Children) == 0 &&
		base != nil && scan.TableDef != nil && scan.TableDef.TblId == base.TblId &&
		objectRefMatchesTable(scan.ObjRef, base)
}

func loadPromotionSkipProjects(nodes []*plan.Node, id int32) *plan.Node {
	n := nodes[id]
	for n.NodeType == plan.Node_PROJECT && len(n.Children) == 1 {
		n = nodes[n.Children[0]]
	}
	return n
}

func reachableLoadPlanNodes(qry *plan.Query) (map[int32]struct{}, bool) {
	reachable := make(map[int32]struct{}, len(qry.Nodes))
	visiting := make(map[int32]struct{}, len(qry.Nodes))
	var visit func(int32) bool
	visit = func(nodeID int32) bool {
		if nodeID < 0 || int(nodeID) >= len(qry.Nodes) || qry.Nodes[nodeID] == nil {
			return false
		}
		if _, ok := reachable[nodeID]; ok {
			return true
		}
		if _, ok := visiting[nodeID]; ok {
			return false
		}
		visiting[nodeID] = struct{}{}
		defer delete(visiting, nodeID)
		n := qry.Nodes[nodeID]
		if n.NodeType == plan.Node_SINK_SCAN {
			if len(n.Children) != 0 || len(n.SourceStep) != 1 {
				return false
			}
			step := n.SourceStep[0]
			if step < 0 || int(step) >= len(qry.Steps) {
				return false
			}
			root := qry.Steps[step]
			if root < 0 || int(root) >= len(qry.Nodes) || qry.Nodes[root] == nil ||
				qry.Nodes[root].NodeType != plan.Node_SINK || !visit(root) {
				return false
			}
		} else if len(n.SourceStep) != 0 {
			return false
		}
		for _, child := range n.Children {
			if !visit(child) {
				return false
			}
		}
		reachable[nodeID] = struct{}{}
		return true
	}
	for _, root := range qry.Steps {
		if !visit(root) {
			return nil, false
		}
	}
	return reachable, len(reachable) > 0
}

func planNodeDescendsFrom(nodes []*plan.Node, root, target int32) bool {
	seen := make(map[int32]struct{})
	var visit func(int32) bool
	visit = func(nodeID int32) bool {
		if nodeID == target {
			return true
		}
		if nodeID < 0 || int(nodeID) >= len(nodes) || nodes[nodeID] == nil {
			return false
		}
		if _, ok := seen[nodeID]; ok {
			return false
		}
		seen[nodeID] = struct{}{}
		for _, child := range nodes[nodeID].Children {
			if visit(child) {
				return true
			}
		}
		return false
	}
	return visit(root)
}

func loadEstimateEligible(stats *plan.Stats, maxRowLocks float64) bool {
	// Above the configured row budget, the ordinary path is expected to enter
	// owner-side cumulative coarsening, while every later batch still pays to
	// encode, sort, submit, and merge row keys. This estimate is only a cost
	// admission signal: correctness is established independently by the exact
	// source, plan, transaction, lock-target, and snapshot-barrier proofs.
	// Keep the large-input floor as a second gate so the one physical retry is
	// amortized and medium LOAD latency remains on the canonical path.
	if stats == nil || maxRowLocks <= 0 || math.IsNaN(maxRowLocks) || math.IsInf(maxRowLocks, 0) ||
		stats.Outcnt <= maxRowLocks || math.IsNaN(stats.Outcnt) || math.IsInf(stats.Outcnt, 0) ||
		stats.Cost <= 0 || stats.Rowsize <= 0 || math.IsNaN(stats.Cost) ||
		math.IsNaN(stats.Rowsize) || math.IsInf(stats.Cost, 0) || math.IsInf(stats.Rowsize, 0) {
		return false
	}
	estimatedBytes := stats.Cost * stats.Rowsize
	return !math.IsNaN(estimatedBytes) && !math.IsInf(estimatedBytes, 0) &&
		estimatedBytes >= loadUniqueIndexPromotionMinBytes
}

type loadExternalSourceMetadata struct {
	ScanType     int
	FileSize     int64
	Filepath     string
	CompressType string
	Format       string
	Local        bool
}

func loadExternalSourceEligible(node *plan.Node) bool {
	if node == nil || node.ExternScan == nil ||
		node.ExternScan.Type != int32(plan.ExternType_LOAD) ||
		node.ExternScan.LoadType == int32(tree.INLINE) || node.TableDef == nil ||
		node.TableDef.Createsql == "" {
		return false
	}
	var source loadExternalSourceMetadata
	if err := json.Unmarshal([]byte(node.TableDef.Createsql), &source); err != nil ||
		source.ScanType != int(node.ExternScan.LoadType) || source.Local ||
		source.FileSize <= 0 || source.Filepath == "" ||
		(source.Format != tree.CSV && source.Format != tree.JSONLINE) ||
		node.ExternScan.Format != source.Format {
		return false
	}
	return crt.GetCompressType(source.CompressType, source.Filepath) == tree.NOCOMPRESS
}

func ordinaryLoadBaseTable(base *plan.TableDef, targets []*plan.LockTarget) bool {
	if base == nil || base.TblId == 0 || base.Name == "" ||
		base.TableType != catalog.SystemOrdinaryRel || base.IsTemporary ||
		base.Partition != nil || len(base.Fkeys) != 0 || len(base.RefChildTbls) != 0 ||
		catalog.IsHiddenTable(base.Name) {
		return false
	}
	for _, target := range targets {
		if target != nil && target.TableId == base.TblId && target.ObjRef != nil {
			schema, ok := objectRefSchema(target.ObjRef)
			return ok && !strings.EqualFold(schema, catalog.MO_CATALOG) &&
				target.ObjRef.SubscriptionName == "" && target.ObjRef.PubInfo == nil
		}
	}
	return false
}

func objectRefSchema(ref *plan.ObjectRef) (string, bool) {
	if ref == nil {
		return "", false
	}
	if ref.DbName != "" && ref.SchemaName != "" &&
		!strings.EqualFold(ref.DbName, ref.SchemaName) {
		return "", false
	}
	if ref.SchemaName != "" {
		return ref.SchemaName, true
	}
	return ref.DbName, ref.DbName != ""
}

func admittedLoadBasePKType(base *plan.TableDef) (plan.Type, bool) {
	if base == nil || base.Pkey == nil || catalog.IsFakePkName(base.Pkey.PkeyColName) {
		return plan.Type{}, false
	}
	if base.Pkey.PkeyColName == catalog.CPrimaryKeyColName {
		col := base.Pkey.CompPkeyCol
		if col == nil || len(base.Pkey.Names) < 2 || types.T(col.Typ.Id) != types.T_varchar ||
			col.Typ.Width != types.MaxVarcharLen || col.Typ.Charset != uint32(types.CharsetBinary) {
			return plan.Type{}, false
		}
		return col.Typ, true
	}
	typ, ok := physicalPrimaryKeyType(base)
	if !ok || !admittedLoadTableLockPKType(typ) {
		return plan.Type{}, false
	}
	return typ, true
}

// admittedLoadTableLockPKType mirrors the types for which lockop can encode a
// full-domain range. UNIQUE hidden tables preserve a single key's physical type
// and use binary varchar for composite keys, so restricting this to one integer
// type would silently make the optimization inapplicable to the target LOADs.
func admittedLoadTableLockPKType(typ plan.Type) bool {
	return lockop.SupportsTotalLockTableRange(plan2.MakeTypeByPlan2Type(typ))
}

func physicalPrimaryKeyType(table *plan.TableDef) (plan.Type, bool) {
	if table == nil || table.Pkey == nil || table.Pkey.PkeyColName == "" {
		return plan.Type{}, false
	}
	if table.Pkey.PkeyColName == catalog.CPrimaryKeyColName && table.Pkey.CompPkeyCol != nil {
		return table.Pkey.CompPkeyCol.Typ, true
	}
	idx, ok := table.Name2ColIndex[table.Pkey.PkeyColName]
	if !ok || idx < 0 || int(idx) >= len(table.Cols) || table.Cols[idx] == nil ||
		table.Cols[idx].Name != table.Pkey.PkeyColName {
		return plan.Type{}, false
	}
	return table.Cols[idx].Typ, true
}

func admittedLoadIndexAlgorithm(indexDef *plan.IndexDef) bool {
	algo := strings.ToLower(indexDef.IndexAlgo)
	if algo != strings.ToLower(catalog.MoIndexDefaultAlgo.ToString()) &&
		algo != strings.ToLower(catalog.MoIndexBTreeAlgo.ToString()) {
		return false
	}
	async, err := indexplugin.IsAsync(indexDef.IndexAlgo, indexDef.IndexAlgoParams)
	return err == nil && !async
}

func objectRefMatchesTable(ref *plan.ObjectRef, table *plan.TableDef) bool {
	return ref != nil && table != nil && ref.Obj > 0 && uint64(ref.Obj) == table.TblId &&
		ref.ObjName == table.Name
}

func planTypeEqual(left, right plan.Type) bool {
	return plan2.MakeTypeByPlan2Type(left).Eq(plan2.MakeTypeByPlan2Type(right))
}

// maybePromoteLoadUniqueIndexes runs after ordinary base-table locking and
// before any source initialization. nil means exact-main execution continues;
// successful promotion returns the existing physical-retry signal.
func (c *Compile) maybePromoteLoadUniqueIndexes() error {
	state := c.loadUniqueIndexPromotion
	if state == nil || state.phase == loadUniqueIndexPromotionDisabled ||
		state.phase == loadUniqueIndexPromotionFenced {
		return nil
	}
	if state.phase != loadUniqueIndexPromotionEligible || !c.loadUniqueIndexPromotionOwner ||
		!c.resourceAttemptOwnerEligible || c.executionGeneration != 0 ||
		state.logicalPlan != c.pn || c.planGenerationReused || c.disableRetry ||
		!loadUniqueIndexPromotionTxnEligible(c.proc.GetTxnOperator()) {
		state.disable()
		return nil
	}
	barrier, ok := getLogtailReadBarrier(c.e)
	if !ok {
		state.disable()
		return nil
	}
	txnOp := c.proc.GetTxnOperator()
	budget := client.LockWaitTimeoutFromTxn(txnOp)
	if budget <= 0 {
		state.disable()
		return nil
	}
	hardCap := time.Duration(defines.DefaultLockWaitTimeoutSeconds) * time.Second
	if budget > hardCap {
		budget = hardCap
	}
	parent := c.proc.Ctx
	if parent == nil {
		state.disable()
		return nil
	}
	promotionCtx, cancel := context.WithTimeoutCause(parent, budget, lockservice.ErrLockTimeout)
	defer cancel()

	state.phase = loadUniqueIndexPromotionAcquiring
	frontier, installed, err := executeLoadUniqueIndexPromotion(
		parent,
		promotionCtx,
		state.targets,
		func(ctx context.Context, target loadUniqueIndexPromotionTarget) error {
			return lockop.LockTableForSnapshotRefreshWithContext(
				ctx,
				c.e,
				c.proc,
				target.rowTarget.TableId,
				plan2.MakeTypeByPlan2Type(target.tablePKType),
				lockpb.LockMode_Exclusive,
				false,
			)
		},
		barrier.AcquireLogtailReadBarrier,
		txnOp.UpdateSnapshot,
		func() timestamp.Timestamp { return txnOp.Txn().SnapshotTS },
		recordLoadLogtailReadBarrierDuration,
	)
	if err != nil {
		state.disable()
		return normalizeLoadUniqueIndexPromotionError(parent, promotionCtx, err)
	}
	meta := txnOp.Txn()
	if !installed.Greater(frontier) || !meta.SnapshotTS.Greater(frontier) ||
		!loadUniqueIndexPromotionTxnEligible(txnOp) {
		state.disable()
		return moerr.NewInternalError(parent,
			"LOAD unique-index promotion did not install a snapshot after the logtail frontier")
	}

	state.txnID = bytes.Clone(meta.ID)
	state.firstPhysicalGeneration = c.executionGeneration
	state.frontier = frontier
	state.installedSnapshot = installed
	state.phase = loadUniqueIndexPromotionFenced
	return moerr.NewTxnNeedRetry(parent)
}

type loadUniqueIndexPromotionLockFunc func(context.Context, loadUniqueIndexPromotionTarget) error
type loadUniqueIndexPromotionBarrierFunc func(context.Context) (timestamp.Timestamp, error)
type loadUniqueIndexPromotionUpdateSnapshotFunc func(context.Context, timestamp.Timestamp) error
type loadUniqueIndexPromotionSnapshotFunc func() timestamp.Timestamp
type loadUniqueIndexPromotionMetricFunc func(context.Context, context.Context, time.Duration, error)

func executeLoadUniqueIndexPromotion(
	parent context.Context,
	ctx context.Context,
	targets []loadUniqueIndexPromotionTarget,
	lockTable loadUniqueIndexPromotionLockFunc,
	readBarrier loadUniqueIndexPromotionBarrierFunc,
	updateSnapshot loadUniqueIndexPromotionUpdateSnapshotFunc,
	currentSnapshot loadUniqueIndexPromotionSnapshotFunc,
	recordBarrier loadUniqueIndexPromotionMetricFunc,
) (timestamp.Timestamp, timestamp.Timestamp, error) {
	for _, target := range targets {
		if err := lockTable(ctx, target); err != nil {
			return timestamp.Timestamp{}, timestamp.Timestamp{}, err
		}
	}
	start := time.Now()
	frontier, err := readBarrier(ctx)
	recordBarrier(parent, ctx, time.Since(start), err)
	if err != nil {
		return timestamp.Timestamp{}, timestamp.Timestamp{}, err
	}
	if err = updateSnapshot(ctx, frontier); err != nil {
		return timestamp.Timestamp{}, timestamp.Timestamp{}, err
	}
	installed := currentSnapshot()
	if !installed.Greater(frontier) {
		return timestamp.Timestamp{}, timestamp.Timestamp{}, moerr.NewInternalError(
			ctx, "transaction snapshot did not advance after LOAD logtail read barrier")
	}
	return frontier, installed, nil
}

func normalizeLoadUniqueIndexPromotionError(parent, promotion context.Context, err error) error {
	if parentErr := parent.Err(); parentErr != nil {
		return parentErr
	}
	if context.Cause(promotion) == lockservice.ErrLockTimeout {
		return lockservice.ErrLockTimeout
	}
	return err
}

func recordLoadLogtailReadBarrierDuration(
	parent context.Context,
	promotion context.Context,
	duration time.Duration,
	err error,
) {
	seconds := duration.Seconds()
	switch {
	case err == nil:
		v2.TxnLoadLogtailReadBarrierSuccessDurationHistogram.Observe(seconds)
	case errorsIsCanceled(parent, promotion, err):
		v2.TxnLoadLogtailReadBarrierCanceledDurationHistogram.Observe(seconds)
	case errorsIsTimeout(parent, promotion, err):
		v2.TxnLoadLogtailReadBarrierTimeoutDurationHistogram.Observe(seconds)
	default:
		v2.TxnLoadLogtailReadBarrierErrorDurationHistogram.Observe(seconds)
	}
}

func errorsIsCanceled(parent, promotion context.Context, err error) bool {
	return parent.Err() == context.Canceled || context.Cause(promotion) == context.Canceled ||
		errors.Is(err, context.Canceled)
}

func errorsIsTimeout(parent, promotion context.Context, err error) bool {
	return parent.Err() == context.DeadlineExceeded ||
		context.Cause(promotion) == context.DeadlineExceeded ||
		context.Cause(promotion) == lockservice.ErrLockTimeout ||
		errors.Is(err, context.DeadlineExceeded) || errors.Is(err, lockservice.ErrLockTimeout)
}

func (s *loadUniqueIndexPromotionState) validateRetryProof(c *Compile) error {
	if s == nil || s.phase != loadUniqueIndexPromotionFenced || c == nil || c.pn != s.logicalPlan ||
		c.executionGeneration <= s.firstPhysicalGeneration || c.planGenerationReused || c.isInternal ||
		!c.hasPlanSnapshotTS || !c.planSnapshotTS.Equal(s.installedSnapshot) ||
		len(s.targets) == 0 || len(s.txnID) == 0 || !s.installedSnapshot.Greater(s.frontier) {
		return moerr.NewInternalErrorNoCtx("invalid LOAD unique-index promotion retry proof")
	}
	txnOp := c.proc.GetTxnOperator()
	if !loadUniqueIndexPromotionTxnEligible(txnOp) {
		return moerr.NewInternalErrorNoCtx("LOAD unique-index promotion transaction is no longer eligible")
	}
	meta := txnOp.Txn()
	if !bytes.Equal(meta.ID, s.txnID) || !meta.SnapshotTS.Greater(s.frontier) {
		return moerr.NewInternalErrorNoCtx("LOAD unique-index promotion retry proof does not match transaction generation")
	}
	return nil
}

func (s *loadUniqueIndexPromotionState) coversRowTarget(target *plan.LockTarget) bool {
	if s == nil || target == nil {
		return false
	}
	idx, found := slices.BinarySearchFunc(
		s.targets,
		target.TableId,
		func(promoted loadUniqueIndexPromotionTarget, tableID uint64) int {
			switch {
			case promoted.rowTarget == nil || promoted.rowTarget.TableId < tableID:
				return -1
			case promoted.rowTarget.TableId > tableID:
				return 1
			default:
				return 0
			}
		},
	)
	if !found {
		return false
	}
	// Admission rejects duplicate physical table IDs, so one exact protobuf
	// comparison closes the proof without an O(targets*indexes) retry-compile
	// scan on unusually wide index sets.
	promoted := s.targets[idx]
	return promoted.rowTarget != nil && proto.Equal(promoted.rowTarget, target)
}

// onLoadUniqueIndexPromotionRetry disables an incomplete protocol before an
// unrelated retry. A completed proof survives only ordinary physical retries;
// a logical rebuild always invalidates it before rebuilding the plan.
func (c *Compile) onLoadUniqueIndexPromotionRetry(rebuildPlan bool) {
	state := c.loadUniqueIndexPromotion
	if state == nil {
		return
	}
	if rebuildPlan || state.phase != loadUniqueIndexPromotionFenced {
		state.disable()
	}
}
