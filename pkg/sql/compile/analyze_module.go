// Copyright 2024 Matrix Origin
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

package compile

import (
	"bytes"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/matrixorigin/matrixone/pkg/common"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/connector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/dispatch"
	"github.com/matrixorigin/matrixone/pkg/sql/models"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/util"
	"github.com/matrixorigin/matrixone/pkg/util/resource"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type AnalyzeModule struct {
	// curNodeIdx is the current Node index when compilePlanScope
	curNodeIdx int
	// isFirst is the first opeator in pipeline for plan Node
	isFirst               bool
	qry                   *plan.Query
	phyPlan               *models.PhyPlan
	remotePhyPlans        []models.PhyPlan
	partialExecutionPlan  *models.PhyPlan
	partialExecutionQuery *plan.Query
	fusedBackfillOutputs  []fusedBackfillOutput // compile topology, retained across prepared executions
	// Added read-write lock
	mu                              sync.RWMutex
	retryTimes                      int
	explainPhyBuffer                *bytes.Buffer
	remoteUsage                     resource.Usage
	remoteMemory                    resource.MemoryTotals
	remoteAllocation                resource.AllocationAccountTotals
	remoteQuality                   resource.QualityFlags
	remoteMissingFragments          uint64
	remoteMissingMemoryDomains      uint64
	remoteReports                   uint64
	remotePendingAllocationGroups   map[string]uint64
	remoteCompletedAllocationGroups map[string]struct{}
}

// remoteResourceSnapshot is a by-value view of the terminal resource facts
// received from descendant remote runs. The direct report count is kept
// separately from the nested missing counts so each hop can account for the
// remote scopes it expected to hear from exactly once.
type remoteResourceSnapshot struct {
	Usage                     resource.Usage
	Memory                    resource.MemoryTotals
	Allocation                resource.AllocationAccountTotals
	Quality                   resource.QualityFlags
	MissingFragmentCount      uint64
	MissingMemoryDomainCount  uint64
	DirectReportCount         uint64
	PendingAllocationGroups   []remoteAllocationGroupPending
	CompletedAllocationGroups []string
}

// Reset When Compile reused, reset AnalyzeModule to prevent resource accumulation
func (anal *AnalyzeModule) Reset(isPrepare bool, isTpQuery bool) {
	if anal != nil {
		anal.mu.Lock()
		defer anal.mu.Unlock()
		if !isPrepare {
			anal.phyPlan = nil
		} else if anal.phyPlan != nil {
			// Prepared topology is reusable; the previous request summary is not.
			// An early Run failure may bypass the normal summary refresh.
			anal.phyPlan.Resource = nil
		}

		anal.remotePhyPlans = nil
		anal.partialExecutionPlan, anal.partialExecutionQuery = nil, nil
		anal.explainPhyBuffer = nil
		anal.retryTimes = 0
		anal.remoteUsage = resource.Usage{}
		anal.remoteMemory = resource.MemoryTotals{}
		anal.remoteAllocation = resource.AllocationAccountTotals{}
		anal.remoteQuality = 0
		anal.remoteMissingFragments = 0
		anal.remoteMissingMemoryDomains = 0
		anal.remoteReports = 0
		anal.remotePendingAllocationGroups = nil
		anal.remoteCompletedAllocationGroups = nil
		if anal.qry != nil {
			// BackgroundQueries are populated from operator statistics after an
			// execution. They are runtime diagnostics rather than immutable plan
			// content, so a reused prepared plan must start each generation empty.
			anal.qry.BackgroundQueries = nil
			for _, node := range anal.qry.Nodes {
				if node.AnalyzeInfo == nil {
					node.AnalyzeInfo = new(plan.AnalyzeInfo)
				} else {
					node.AnalyzeInfo.Reset()
				}
			}
		}
	}

}

func (anal *AnalyzeModule) appendRemoteResource(
	delta resource.Delta,
	memory resource.MemoryTotals,
	allocation resource.AllocationAccountTotals,
	missingFragments uint64,
	missingMemoryDomains uint64,
	pendingAllocationGroups []remoteAllocationGroupPending,
	completedAllocationGroups []string,
) {
	if anal == nil {
		return
	}
	anal.mu.Lock()
	defer anal.mu.Unlock()
	quality := delta.Quality
	quality |= resource.MergeUsage(&anal.remoteUsage, delta.Usage)
	quality |= resource.MergeMemoryTotals(&anal.remoteMemory, memory)
	quality |= resource.MergeAllocationAccountTotals(
		&anal.remoteAllocation,
		allocation,
	)
	anal.remoteMissingFragments, quality = addCheckedRemoteCounter(
		anal.remoteMissingFragments, missingFragments, quality)
	anal.remoteMissingMemoryDomains, quality = addCheckedRemoteCounter(
		anal.remoteMissingMemoryDomains, missingMemoryDomains, quality)
	anal.remoteReports, quality = addCheckedRemoteCounter(anal.remoteReports, 1, quality)
	if len(completedAllocationGroups) > 0 && anal.remoteCompletedAllocationGroups == nil {
		anal.remoteCompletedAllocationGroups = make(map[string]struct{})
	}
	for _, key := range completedAllocationGroups {
		if key == "" {
			quality |= resource.QualityInvariantFailure
			continue
		}
		anal.remoteCompletedAllocationGroups[key] = struct{}{}
		delete(anal.remotePendingAllocationGroups, key)
	}
	if len(pendingAllocationGroups) > 0 && anal.remotePendingAllocationGroups == nil {
		anal.remotePendingAllocationGroups = make(map[string]uint64)
	}
	for _, signal := range pendingAllocationGroups {
		if signal.Key == "" || signal.Count == 0 {
			quality |= resource.QualityInvariantFailure
			continue
		}
		if _, completed := anal.remoteCompletedAllocationGroups[signal.Key]; !completed {
			anal.remotePendingAllocationGroups[signal.Key], quality =
				addCheckedRemoteCounter(
					anal.remotePendingAllocationGroups[signal.Key],
					signal.Count,
					quality,
				)
		}
	}
	anal.remoteQuality |= quality
}

func sortedRemoteAllocationGroupKeys(values map[string]struct{}) []string {
	if len(values) == 0 {
		return nil
	}
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	return keys
}

func sortedRemoteAllocationGroupPending(
	values map[string]uint64,
) []remoteAllocationGroupPending {
	if len(values) == 0 {
		return nil
	}
	signals := make([]remoteAllocationGroupPending, 0, len(values))
	for key, count := range values {
		signals = append(signals, remoteAllocationGroupPending{
			Key:   key,
			Count: count,
		})
	}
	slices.SortFunc(signals, func(a, b remoteAllocationGroupPending) int {
		return strings.Compare(a.Key, b.Key)
	})
	return signals
}

func (anal *AnalyzeModule) remoteResourceSummary() remoteResourceSnapshot {
	if anal == nil {
		return remoteResourceSnapshot{}
	}
	anal.mu.RLock()
	defer anal.mu.RUnlock()
	return remoteResourceSnapshot{
		Usage:                    anal.remoteUsage,
		Memory:                   anal.remoteMemory,
		Allocation:               anal.remoteAllocation,
		Quality:                  anal.remoteQuality,
		MissingFragmentCount:     anal.remoteMissingFragments,
		MissingMemoryDomainCount: anal.remoteMissingMemoryDomains,
		DirectReportCount:        anal.remoteReports,
		PendingAllocationGroups: sortedRemoteAllocationGroupPending(
			anal.remotePendingAllocationGroups,
		),
		CompletedAllocationGroups: sortedRemoteAllocationGroupKeys(
			anal.remoteCompletedAllocationGroups,
		),
	}
}

func (anal *AnalyzeModule) AppendRemotePhyPlan(remotePhyPlan models.PhyPlan) {
	anal.mu.Lock()
	defer anal.mu.Unlock()
	anal.remotePhyPlans = append(anal.remotePhyPlans, remotePhyPlan)
}

func (anal *AnalyzeModule) GetPhyPlan() *models.PhyPlan {
	if anal.partialExecutionPlan != nil {
		return anal.partialExecutionPlan
	}
	return anal.phyPlan
}

// GetPartialExecutionQuery returns the matching logical view until release.
func (anal *AnalyzeModule) GetPartialExecutionQuery() *plan.Query {
	return anal.partialExecutionQuery
}

func (anal *AnalyzeModule) GetExplainPhyBuffer() *bytes.Buffer {
	return anal.explainPhyBuffer
}

func (anal *AnalyzeModule) TypeName() string {
	return "compile.analyzeModule"
}

func newAnalyzeModule() *AnalyzeModule {
	return reuse.Alloc[AnalyzeModule](nil)
}

func (anal *AnalyzeModule) release() {
	// there are 3 situations to release analyzeInfo
	// 1 is free analyzeInfo of Local CN when release analyze
	// 2 is free analyzeInfo of remote CN before transfer back
	// 3 is free analyzeInfo of remote CN when errors happen before transfer back
	// this is situation 1
	//for i := range a.analInfos {
	//	reuse.Free[process.AnalyzeInfo](a.analInfos[i], nil)
	//}
	reuse.Free(anal, nil)
}

func (c *Compile) initAnalyzeModule(qry *plan.Query) {
	if len(qry.Nodes) == 0 {
		panic("empty logic plan")
	}

	c.anal = newAnalyzeModule()
	c.anal.qry = qry
	c.anal.curNodeIdx = int(qry.Steps[0])
	for _, node := range c.anal.qry.Nodes {
		if node.AnalyzeInfo == nil {
			node.AnalyzeInfo = new(plan.AnalyzeInfo)
		} else {
			node.AnalyzeInfo.Reset()
		}
	}
}

func (c *Compile) GetAnalyzeModule() *AnalyzeModule {
	return c.anal
}

// setAnalyzeCurrent Update the specific scopes's instruction to true
// then update the current idx
func (c *Compile) setAnalyzeCurrent(updateScopes []*Scope, nextId int) {
	if updateScopes != nil {
		updateScopesLastFlag(updateScopes)
	}

	c.anal.curNodeIdx = nextId
	c.anal.isFirst = true
}

func updateScopesLastFlag(updateScopes []*Scope) {
	for _, s := range updateScopes {
		if s.RootOp == nil {
			continue
		}
		s.RootOp.GetOperatorBase().IsLast = true
	}
}

type partitionRoundKey struct {
	nodeIdx                                    int
	round, bucketOffset, bucketCount, rowLimit uint64
}

type backgroundQueryCollector struct {
	query           *plan.Query
	partitionRounds map[partitionRoundKey]int
}

func (c *backgroundQueryCollector) add(nodeIdx int, queries []*plan.Query) {
	for _, query := range queries {
		round, ok := vectorindex.DecodeIvfSearchRoundDiagnostic(query)
		if !ok || !round.Partitioned {
			c.query.BackgroundQueries = append(c.query.BackgroundQueries, query)
			continue
		}

		// A distributed scalar scan uses the same logical plan node across CNs.
		// Keep independent scans and different probe windows separate.
		key := partitionRoundKey{
			nodeIdx: nodeIdx, round: round.Round, rowLimit: round.RowLimit,
			bucketOffset: round.BucketOffset, bucketCount: round.BucketCount,
		}
		if index, found := c.partitionRounds[key]; found {
			merged, _ := vectorindex.DecodeIvfSearchRoundDiagnostic(c.query.BackgroundQueries[index])
			merged.OutputRows += round.OutputRows
			merged.Exhausted = merged.Exhausted && round.Exhausted
			if round.AutoCounted {
				merged.AutoCounted = true
				merged.AutoCount += round.AutoCount
				merged.AutoExact += round.AutoExact
				merged.AutoIndex += round.AutoIndex
			}
			c.query.BackgroundQueries[index] = vectorindex.EncodeIvfSearchRoundDiagnostic(merged)
			continue
		}
		if c.partitionRounds == nil {
			c.partitionRounds = make(map[partitionRoundKey]int)
		}
		c.partitionRounds[key] = len(c.query.BackgroundQueries)
		round.Partitioned = false
		c.query.BackgroundQueries = append(c.query.BackgroundQueries, vectorindex.EncodeIvfSearchRoundDiagnostic(round))
	}
}

// applyOpStatsToNode Recursive traversal of PhyOperator tree,
// and add OpStats statistics to the corresponding NodeAnalyze Info
func applyOpStatsToNode(op *models.PhyOperator, background *backgroundQueryCollector, nodes []*plan.Node, scopeParalleInfo *ParallelScopeInfo) {
	if op == nil {
		return
	}

	// Search for Plan Node based on NodeIdx and add OpStats statistical information to NodeAnalyze Info
	if op.NodeIdx >= 0 && op.NodeIdx < len(nodes) && op.OpStats != nil {
		node := nodes[op.NodeIdx]
		if node.AnalyzeInfo == nil {
			node.AnalyzeInfo = &plan.AnalyzeInfo{}
		}
		if op.IsFirst {
			node.AnalyzeInfo.InputRows += op.OpStats.InputRows
			node.AnalyzeInfo.InputSize += op.OpStats.InputSize
		}
		if op.IsLast {
			node.AnalyzeInfo.OutputRows += op.OpStats.OutputRows
			node.AnalyzeInfo.OutputSize += op.OpStats.OutputSize
			if node.AnalyzeInfo.OutrowsMin == 0 {
				node.AnalyzeInfo.OutrowsMin = op.OpStats.OutputRows
			}
			node.AnalyzeInfo.OutrowsMin = min(node.AnalyzeInfo.OutrowsMin, op.OpStats.OutputRows)
			node.AnalyzeInfo.OutrowsMax = max(node.AnalyzeInfo.OutrowsMax, op.OpStats.OutputRows)
		}
		node.AnalyzeInfo.TimeConsumed += op.OpStats.TimeConsumed
		node.AnalyzeInfo.MemorySize += op.OpStats.MemorySize
		node.AnalyzeInfo.MemoryMax = max(node.AnalyzeInfo.MemoryMax, op.OpStats.MemorySize)

		node.AnalyzeInfo.SpillSize += op.OpStats.SpillSize
		node.AnalyzeInfo.SpillRows += op.OpStats.SpillRows
		node.AnalyzeInfo.SpillMax = max(node.AnalyzeInfo.SpillMax, op.OpStats.SpillSize)

		if op.IsLast {
			if node.AnalyzeInfo.MemoryMin == 0 {
				node.AnalyzeInfo.MemoryMin = op.OpStats.MemorySize
			}
			node.AnalyzeInfo.MemoryMin = min(node.AnalyzeInfo.MemoryMin, op.OpStats.MemorySize)

			if node.AnalyzeInfo.SpillMin == 0 {
				node.AnalyzeInfo.SpillMin = op.OpStats.SpillSize
			}
			node.AnalyzeInfo.SpillMin = min(node.AnalyzeInfo.SpillMin, op.OpStats.SpillSize)
		}

		node.AnalyzeInfo.WaitTimeConsumed += op.OpStats.WaitTimeConsumed
		node.AnalyzeInfo.ScanBytes += op.OpStats.ScanBytes
		node.AnalyzeInfo.ReadSize += op.OpStats.ReadSize
		node.AnalyzeInfo.S3ReadSize += op.OpStats.S3ReadSize
		node.AnalyzeInfo.DiskReadSize += op.OpStats.DiskReadSize
		node.AnalyzeInfo.NetworkIO += op.OpStats.NetworkIO
		node.AnalyzeInfo.InputBlocks += op.OpStats.InputBlocks

		node.AnalyzeInfo.S3List += op.OpStats.S3List
		node.AnalyzeInfo.S3Head += op.OpStats.S3Head
		node.AnalyzeInfo.S3Put += op.OpStats.S3Put
		node.AnalyzeInfo.S3Get += op.OpStats.S3Get
		node.AnalyzeInfo.S3Delete += op.OpStats.S3Delete
		node.AnalyzeInfo.S3DeleteMul += op.OpStats.S3DeleteMul
		node.AnalyzeInfo.DiskIO += op.OpStats.DiskIO

		node.AnalyzeInfo.CacheRead += op.OpStats.CacheRead
		node.AnalyzeInfo.CacheHit += op.OpStats.CacheHit
		node.AnalyzeInfo.CacheMemoryRead += op.OpStats.CacheMemoryRead
		node.AnalyzeInfo.CacheMemoryHit += op.OpStats.CacheMemoryHit
		node.AnalyzeInfo.CacheDiskRead += op.OpStats.CacheDiskRead
		node.AnalyzeInfo.CacheDiskHit += op.OpStats.CacheDiskHit
		node.AnalyzeInfo.CacheRemoteRead += op.OpStats.CacheRemoteRead
		node.AnalyzeInfo.CacheRemoteHit += op.OpStats.CacheRemoteHit

		node.AnalyzeInfo.WrittenRows += op.OpStats.WrittenRows
		node.AnalyzeInfo.DeletedRows += op.OpStats.DeletedRows

		node.AnalyzeInfo.ScanTime += op.OpStats.GetMetricByKey(process.OpScanTime)
		node.AnalyzeInfo.InsertTime += op.OpStats.GetMetricByKey(process.OpInsertTime)
		node.AnalyzeInfo.WaitLockTime += op.OpStats.GetMetricByKey(process.OpWaitLockTime)

		if _, isMinorOp := vm.MinorOpMap[op.OpName]; isMinorOp {
			isMinor := true
			if op.OpName == vm.OperatorToStrMap[vm.Filter] {
				if op.OpName != vm.OperatorToStrMap[vm.TableScan] && op.OpName != vm.OperatorToStrMap[vm.External] {
					isMinor = false // restrict operator is minor only for scan
				}
			}
			if isMinor {
				scopeParalleInfo.NodeIdxTimeConsumeMinor[op.NodeIdx] += op.OpStats.TimeConsumed
			}
		} else if _, isMajorOp := vm.MajorOpMap[op.OpName]; isMajorOp {
			scopeParalleInfo.NodeIdxTimeConsumeMajor[op.NodeIdx] += op.OpStats.TimeConsumed
		}

		if background != nil {
			background.add(op.NodeIdx, op.OpStats.BackgroundQueries)
		}
	}

	// Recursive processing of sub operators
	for _, childOp := range op.Children {
		applyOpStatsToNode(childOp, background, nodes, scopeParalleInfo)
	}
}

// processPhyScope Recursive traversal of PhyScope and processing of PhyOperators within it
func processPhyScope(scope *models.PhyScope, background *backgroundQueryCollector, nodes []*plan.Node, stats *statistic.StatsInfo) {
	if scope == nil {
		return
	}

	stats.AddScopePrepareDuration(scope.PrepareTimeConsumed)
	// handle current Scope operator pipeline
	if scope.RootOperator != nil {
		scopeParallInfo := NewParallelScopeInfo()
		applyOpStatsToNode(scope.RootOperator, background, nodes, scopeParallInfo)

		for nodeIdx, timeConsumeMajor := range scopeParallInfo.NodeIdxTimeConsumeMajor {
			nodes[nodeIdx].AnalyzeInfo.TimeConsumedArrayMajor = append(nodes[nodeIdx].AnalyzeInfo.TimeConsumedArrayMajor, timeConsumeMajor)
		}

		for nodeIdx, timeConsumeMinor := range scopeParallInfo.NodeIdxTimeConsumeMinor {
			nodes[nodeIdx].AnalyzeInfo.TimeConsumedArrayMinor = append(nodes[nodeIdx].AnalyzeInfo.TimeConsumedArrayMinor, timeConsumeMinor)
		}
	}

	// handle preScopes recursively
	for _, preScope := range scope.PreScopes {
		processPhyScope(&preScope, background, nodes, stats)
	}
}

func (c *Compile) fillPlanNodeAnalyzeInfo(stats *statistic.StatsInfo) {
	if c.anal == nil {
		return
	}

	background := backgroundQueryCollector{query: c.anal.qry}
	// handle local scopes
	for _, localScope := range c.anal.phyPlan.LocalScope {
		processPhyScope(&localScope, &background, c.anal.qry.Nodes, stats)
	}

	// handle remote run scopes
	for _, remoteScope := range c.anal.phyPlan.RemoteScope {
		processPhyScope(&remoteScope, &background, c.anal.qry.Nodes, stats)
	}
}

//----------------------------------------------------------------------------------------------------------------------

func ConvertScopeToPhyScope(scope *Scope, receiverMap map[*process.WaitRegister]int) models.PhyScope {
	phyScope := models.PhyScope{
		Magic:        scope.Magic.String(),
		Mcpu:         int8(scope.NodeInfo.Mcpu),
		DataSource:   ConvertSourceToPhySource(scope.DataSource),
		PreScopes:    []models.PhyScope{},
		RootOperator: ConvertOperatorToPhyOperator(scope.RootOp, receiverMap),
	}

	if scope.ScopeAnalyzer != nil {
		phyScope.PrepareTimeConsumed = scope.ScopeAnalyzer.TimeConsumed
	}

	if scope.Proc != nil {
		phyScope.Receiver = getScopeReceiver(scope, scope.Proc.Reg.MergeReceivers, receiverMap)
	}

	for _, preScope := range scope.PreScopes {
		phyScope.PreScopes = append(phyScope.PreScopes, ConvertScopeToPhyScope(preScope, receiverMap))
	}

	return phyScope
}

func UpdatePreparePhyScope(scope *Scope, phyScope models.PhyScope) bool {
	res := UpdatePreparePhyOperator(scope.RootOp, phyScope.RootOperator)
	if !res {
		return false
	}
	if scope.ScopeAnalyzer != nil {
		phyScope.PrepareTimeConsumed = scope.ScopeAnalyzer.TimeConsumed
	}

	if len(scope.PreScopes) != len(phyScope.PreScopes) {
		return false
	}
	for i, preScope := range scope.PreScopes {
		res = UpdatePreparePhyScope(preScope, phyScope.PreScopes[i])
		if !res {
			return res
		}
	}
	return true
}

func getScopeReceiver(s *Scope, rs []*process.WaitRegister, rmp map[*process.WaitRegister]int) []models.PhyReceiver {
	receivers := make([]models.PhyReceiver, 0)
	for i := range rs {
		remote := ""
		for _, u := range s.RemoteReceivRegInfos {
			if u.Idx == i {
				remote = u.Uuid.String()
				break
			}
		}
		if id, ok := rmp[rs[i]]; ok {
			receivers = append(receivers, models.PhyReceiver{
				Idx:        id,
				RemoteUuid: remote,
			})
		} else {
			receivers = append(receivers, models.PhyReceiver{
				Idx:        -1, // "unknown"
				RemoteUuid: remote,
			})
		}
	}
	return receivers
}

// phyOpArena pre-allocates backing storage for PhyOperator nodes and their
// Children pointer slices, reducing per-node heap allocations to zero.
type phyOpArena struct {
	nodes    []models.PhyOperator
	childBuf []*models.PhyOperator
}

// ConvertOperatorToPhyOperator converts an Operator tree to a PhyOperator tree.
// All PhyOperator nodes and child-pointer slices are allocated from a single
// arena to minimize heap allocations and reduce GC pressure.
func ConvertOperatorToPhyOperator(op vm.Operator, rmp map[*process.WaitRegister]int) *models.PhyOperator {
	if op == nil {
		return nil
	}
	n := countOperators(op)
	arena := phyOpArena{
		nodes:    make([]models.PhyOperator, 0, n),
		childBuf: make([]*models.PhyOperator, 0, n),
	}
	return convertOperatorToPhyOperator(op, rmp, &arena)
}

func countOperators(op vm.Operator) int {
	if op == nil {
		return 0
	}
	n := 1 + len(privateNodes(op))
	for _, child := range op.GetOperatorBase().Children {
		n += countOperators(child)
	}
	return n
}

// privateNodes returns the plan nodes op executes outside its Children. They
// are published as op's children, after the real ones.
func privateNodes(op vm.Operator) []vm.AnalyzedNode {
	if p, ok := op.(vm.PrivateAnalysis); ok {
		return p.AnalyzedNodes()
	}
	return nil
}

func convertOperatorToPhyOperator(op vm.Operator, rmp map[*process.WaitRegister]int, arena *phyOpArena) *models.PhyOperator {
	if op == nil {
		return nil
	}

	base := op.GetOperatorBase()
	arena.nodes = append(arena.nodes, models.PhyOperator{
		OpName:       op.OpType().String(),
		NodeIdx:      base.Idx,
		DestReceiver: getDestReceiver(op, rmp),
		IsFirst:      base.IsFirst,
		IsLast:       base.IsLast,
	})
	phyOp := &arena.nodes[len(arena.nodes)-1]

	if base.IsFirst {
		phyOp.Status |= 1 << 0
	}
	if base.IsLast {
		phyOp.Status |= 1 << 1
	}

	if base.OpAnalyzer != nil {
		phyOp.OpStats = base.OpAnalyzer.GetOpStats()
	}

	children := base.Children
	private := privateNodes(op)
	if total := len(children) + len(private); total > 0 {
		start := len(arena.childBuf)
		for range total {
			arena.childBuf = append(arena.childBuf, nil)
		}
		phyOp.Children = arena.childBuf[start : start+total]
		for i, child := range children {
			phyOp.Children[i] = convertOperatorToPhyOperator(child, rmp, arena)
		}
		for i, node := range private {
			arena.nodes = append(arena.nodes, models.PhyOperator{
				OpName:  op.OpType().String(),
				NodeIdx: node.Idx,
				IsFirst: node.IsFirst,
				IsLast:  node.IsLast,
				OpStats: node.Analyzer.GetOpStats(),
			})
			nodeOp := &arena.nodes[len(arena.nodes)-1]
			if node.IsFirst {
				nodeOp.Status |= 1 << 0
			}
			if node.IsLast {
				nodeOp.Status |= 1 << 1
			}
			phyOp.Children[len(children)+i] = nodeOp
		}
	}
	return phyOp
}

func UpdatePreparePhyOperator(op vm.Operator, phyOp *models.PhyOperator) bool {
	if op == nil {
		return true
	}
	if phyOp == nil {
		return false
	}

	if op.GetOperatorBase().OpAnalyzer != nil {
		phyOp.OpStats = op.GetOperatorBase().OpAnalyzer.GetOpStats()
	}

	children := op.GetOperatorBase().Children
	private := privateNodes(op)
	if len(children)+len(private) != len(phyOp.Children) {
		return false
	}
	for i, child := range children {
		res := UpdatePreparePhyOperator(child, phyOp.Children[i])
		if !res {
			return res
		}
	}
	for i, node := range private {
		nodeOp := phyOp.Children[len(children)+i]
		if nodeOp == nil || nodeOp.NodeIdx != node.Idx {
			return false
		}
		nodeOp.OpStats = node.Analyzer.GetOpStats()
	}
	return true
}

// getDestReceiver returns the DestReceiver of the current Operator.
// Returns nil for operators that have no receivers (the common case).
func getDestReceiver(op vm.Operator, mp map[*process.WaitRegister]int) []models.PhyReceiver {
	id := op.OpType()
	switch id {
	case vm.Connector:
		arg := op.(*connector.Connector)
		if receiverId, ok := mp[arg.Reg]; ok {
			return []models.PhyReceiver{{Idx: receiverId}}
		}
	case vm.Dispatch:
		arg := op.(*dispatch.Dispatch)
		receivers := make([]models.PhyReceiver, 0, len(arg.LocalRegs)+len(arg.RemoteRegs))
		for i := range arg.LocalRegs {
			if receiverId, ok := mp[arg.LocalRegs[i]]; ok {
				receivers = append(receivers, models.PhyReceiver{Idx: receiverId})
			} else {
				receivers = append(receivers, models.PhyReceiver{Idx: -1})
			}
		}
		for _, reg := range arg.RemoteRegs {
			receivers = append(receivers, models.PhyReceiver{
				Idx:        -2,
				RemoteUuid: reg.Uuid.String(),
			})
		}
		return receivers
	}
	return nil
}

func ConvertSourceToPhySource(source *Source) *models.PhySource {
	if source == nil {
		return nil
	}
	return &models.PhySource{
		SchemaName:   source.SchemaName,
		RelationName: source.RelationName,
		Attributes:   source.Attributes,
	}
}

// true means update success, if return false, GenPhyPlan
func (c *Compile) UpdatePreparePhyPlan(runC *Compile) bool {
	//------------------------------------------------------------------------------------------------------
	c.anal.phyPlan.RetryTime = runC.anal.retryTimes
	c.anal.curNodeIdx = runC.anal.curNodeIdx
	c.attachResourceSummary(c.anal.phyPlan)

	if len(runC.scopes) != len(c.anal.phyPlan.LocalScope) {
		return false
	}
	if len(runC.scopes) > 0 {
		for i := range runC.scopes {
			res := UpdatePreparePhyScope(runC.scopes[i], c.anal.phyPlan.LocalScope[i])
			if !res {
				return false
			}
		}
	}
	c.anal.refreshRemoteScopes(runC.anal.remotePhyPlans)
	return true
}

func (c *Compile) GenPhyPlan(runC *Compile) {
	recvMap := make(map[*process.WaitRegister]int)
	scopes := runC.scopes
	for i := range scopes {
		genReceiverMap(scopes[i], recvMap)
	}

	//------------------------------------------------------------------------------------------------------
	c.anal.phyPlan = models.NewPhyPlan()
	c.anal.phyPlan.RetryTime = runC.anal.retryTimes
	c.anal.curNodeIdx = runC.anal.curNodeIdx

	if len(scopes) > 0 {
		for i := range scopes {
			phy := ConvertScopeToPhyScope(scopes[i], recvMap)
			c.anal.phyPlan.LocalScope = append(c.anal.phyPlan.LocalScope, phy)
		}
	}

	c.anal.refreshRemoteScopes(runC.anal.remotePhyPlans)
	c.attachResourceSummary(c.anal.phyPlan)
}

// Remote scopes come from terminal reports for this execution. Rebuilding a
// cached local topology still needs to replace the previous execution's reports.
func (anal *AnalyzeModule) refreshRemoteScopes(reports []models.PhyPlan) {
	clear(anal.phyPlan.RemoteScope)
	anal.phyPlan.RemoteScope = anal.phyPlan.RemoteScope[:0]
	for _, report := range reports {
		anal.phyPlan.RemoteScope = append(anal.phyPlan.RemoteScope, report.LocalScope...)
	}
}

func (c *Compile) attachResourceSummary(plan *models.PhyPlan) {
	if c == nil || c.proc == nil || plan == nil {
		return
	}
	root := resource.RootFromContext(c.proc.GetTopContext())
	if root == nil {
		return
	}
	summary := root.PreResponseSummary()
	plan.Resource = &summary
}

type ParallelScopeInfo struct {
	NodeIdxTimeConsumeMajor map[int]int64
	NodeIdxTimeConsumeMinor map[int]int64
	//scopeId                 int32
}

func NewParallelScopeInfo() *ParallelScopeInfo {
	return &ParallelScopeInfo{
		NodeIdxTimeConsumeMajor: make(map[int]int64),
		NodeIdxTimeConsumeMinor: make(map[int]int64),
	}
}

//---------------------------------------------------------------------------------------------------

type ExplainOption struct {
	Verbose bool
	Analyze bool
}

func getExplainOption(options []tree.OptionElem) *ExplainOption {
	es := new(ExplainOption)

	if options == nil {
		return es
	}

	for _, v := range options {
		switch {
		case strings.EqualFold(v.Name, "VERBOSE"):
			es.Verbose = strings.EqualFold(v.Value, "TRUE") || v.Value == "NULL"
		case strings.EqualFold(v.Name, "ANALYZE"):
			es.Analyze = strings.EqualFold(v.Value, "TRUE") || v.Value == "NULL"
		}
	}

	return es
}

// makeExplainPhyPlanBuffer used to explain phyplan statement
func makeExplainPhyPlanBuffer(
	ss []*Scope,
	queryResult *util.RunResult,
	statsInfo *statistic.StatsInfo,
	anal *AnalyzeModule,
	option *ExplainOption,
) *bytes.Buffer {
	recvMap := make(map[*process.WaitRegister]int)
	for i := range ss {
		genReceiverMap(ss[i], recvMap)
	}

	buf := bytes.NewBuffer(make([]byte, 0, 300))
	explainResourceOverview(queryResult, statsInfo, anal, option, buf)
	explainScopes(ss, 0, recvMap, option, buf)
	return buf
}

func explainResourceOverview(
	queryResult *util.RunResult,
	statsInfo *statistic.StatsInfo,
	anal *AnalyzeModule,
	option *ExplainOption,
	buffer *bytes.Buffer,
) {
	if option.Analyze || option.Verbose {
		gblStats := models.ExtractPhyPlanGlbStats(anal.phyPlan)
		buffer.WriteString("Overview:\n")
		if summary := anal.phyPlan.Resource; summary != nil {
			waitNS, waitQuality := summary.Usage.TotalWaitNS()
			quality := summary.Quality | waitQuality
			fmt.Fprintf(buffer,
				"\tActiveTime:%dns, WaitTime:%dns, MaxDomainPeakMemory:%s, SumDomainPeakMemoryBound:%s, OperatorMemorySum:%dB, Spill:%dB, S3Read:%dB, S3Write:%dB, Attempts:%d, Quality:%s, AffectedRows:%d",
				summary.Usage.ExclusiveActiveNS,
				waitNS,
				common.ConvertUint64BytesToHumanReadable(summary.Memory.MaxDomainPeakLiveBytes),
				common.ConvertUint64BytesToHumanReadable(summary.Memory.SumDomainPeakLiveBytesBound),
				gblStats.MemorySize,
				summary.Usage.SpillBytes,
				summary.Usage.S3ReadBytes,
				summary.Usage.S3WriteBytes,
				summary.AttemptCount,
				quality,
				queryResult.AffectRows,
			)
		} else {
			fmt.Fprintf(buffer,
				"\tMemoryUsage:%dB,  SpillSize:%dB,  DiskI/O:%dB,  NewWorkI/O:%dB, AffectedRows: %d",
				gblStats.MemorySize,
				gblStats.SpillSize,
				gblStats.DiskIOSize,
				gblStats.NetWorkSize,
				queryResult.AffectRows,
			)
		}

		gblStats.WriteParquetPruningSummary(buffer)
		if statsInfo != nil {
			buffer.WriteString("\n")
			// Calculate the total sum of S3 requests for each stage
			list, head, put, get, delete, deleteMul, writtenRows, deletedRows := models.CalcTotalS3Requests(gblStats, statsInfo)

			s3InputEstByRows := objectio.EstimateS3Input(writtenRows)
			fmt.Fprintf(
				buffer,
				"\tS3List:%d, S3Head:%d, S3Put:%d, S3Get:%d, S3Delete:%d, S3DeleteMul:%d, S3InputEstByRows((%d+%d)/8192):%.4f \n",
				list, head, put, get, delete, deleteMul, writtenRows, deletedRows, s3InputEstByRows,
			)

			cpuTimeVal := gblStats.OperatorTimeConsumed +
				int64(statsInfo.ParseStage.ParseDuration+statsInfo.PlanStage.PlanDuration+statsInfo.CompileStage.CompileDuration) +
				statsInfo.PrepareRunStage.ScopePrepareDuration + statsInfo.PrepareRunStage.CompilePreRunOnceDuration -
				statsInfo.PrepareRunStage.CompilePreRunOnceWaitLock - statsInfo.PlanStage.BuildPlanStatsIOConsumption -
				(statsInfo.IOAccessTimeConsumption + statsInfo.S3FSPrefetchFileIOMergerTimeConsumption)
			buffer.WriteString("\tCPU Usage: \n")
			fmt.Fprintf(buffer, "\t\t- Total CPU Time: %dns \n", cpuTimeVal)
			fmt.Fprintf(buffer, "\t\t- CPU Time Detail: Parse(%d)+BuildPlan(%d)+Compile(%d)+PhyExec(%d)+PrepareRun(%d)-PreRunWaitLock(%d)-PlanStatsIO(%d)-IOAccess(%d)-IOMerge(%d)\n",
				statsInfo.ParseStage.ParseDuration,
				statsInfo.PlanStage.PlanDuration,
				statsInfo.CompileStage.CompileDuration,
				gblStats.OperatorTimeConsumed,
				gblStats.ScopePrepareTimeConsumed+statsInfo.PrepareRunStage.CompilePreRunOnceDuration,
				statsInfo.PrepareRunStage.CompilePreRunOnceWaitLock,
				statsInfo.PlanStage.BuildPlanStatsIOConsumption,
				statsInfo.IOAccessTimeConsumption,
				statsInfo.S3FSPrefetchFileIOMergerTimeConsumption)
			fmt.Fprintf(buffer, "\t\t- Permission Authentication Stats Array: %v\n", statsInfo.PermissionAuth)

			//-------------------------------------------------------------------------------------------------------
			if option.Analyze {
				buffer.WriteString("\tQuery Build Plan Stage:\n")
				fmt.Fprintf(buffer, "\t\t- CPU Time: %dns \n", diagnosticExclusiveNS(int64(statsInfo.PlanStage.PlanDuration), statsInfo.PlanStage.BuildPlanStatsIOConsumption))
				fmt.Fprintf(buffer, "\t\t- S3List:%d, S3Head:%d, S3Put:%d, S3Get:%d, S3Delete:%d, S3DeleteMul:%d\n",
					statsInfo.PlanStage.BuildPlanS3Request.List,
					statsInfo.PlanStage.BuildPlanS3Request.Head,
					statsInfo.PlanStage.BuildPlanS3Request.Put,
					statsInfo.PlanStage.BuildPlanS3Request.Get,
					statsInfo.PlanStage.BuildPlanS3Request.Delete,
					statsInfo.PlanStage.BuildPlanS3Request.DeleteMul,
				)
				fmt.Fprintf(buffer, "\t\t- Build Plan Duration: %dns \n", int64(statsInfo.PlanStage.PlanDuration))
				fmt.Fprintf(buffer, "\t\t- Call Stats Duration: %dns \n", statsInfo.PlanStage.BuildPlanStatsDuration)
				fmt.Fprintf(buffer, "\t\t- Call StatsInCache Duration: %dns \n", statsInfo.PlanStage.BuildPlanStatsInCacheDuration)
				fmt.Fprintf(buffer, "\t\t- Call Stats IO Consumption: %dns \n", statsInfo.PlanStage.BuildPlanStatsIOConsumption)
				fmt.Fprintf(buffer, "\t\t- Call Stats S3List:%d, S3Head:%d, S3Put:%d, S3Get:%d, S3Delete:%d, S3DeleteMul:%d\n",
					statsInfo.PlanStage.BuildPlanStatsS3.List,
					statsInfo.PlanStage.BuildPlanStatsS3.Head,
					statsInfo.PlanStage.BuildPlanStatsS3.Put,
					statsInfo.PlanStage.BuildPlanStatsS3.Get,
					statsInfo.PlanStage.BuildPlanStatsS3.Delete,
					statsInfo.PlanStage.BuildPlanStatsS3.DeleteMul,
				)

				//-------------------------------------------------------------------------------------------------------
				buffer.WriteString("\tQuery Compile Stage:\n")
				fmt.Fprintf(buffer, "\t\t- CPU Time: %dns \n", statsInfo.CompileStage.CompileDuration)
				fmt.Fprintf(buffer, "\t\t- S3List:%d, S3Head:%d, S3Put:%d, S3Get:%d, S3Delete:%d, S3DeleteMul:%d\n",
					statsInfo.CompileStage.CompileS3Request.List,
					statsInfo.CompileStage.CompileS3Request.Head,
					statsInfo.CompileStage.CompileS3Request.Put,
					statsInfo.CompileStage.CompileS3Request.Get,
					statsInfo.CompileStage.CompileS3Request.Delete,
					statsInfo.CompileStage.CompileS3Request.DeleteMul,
				)
				fmt.Fprintf(buffer, "\t\t- Compile TableScan Duration: %dns \n", statsInfo.CompileStage.CompileTableScanDuration)

				//-------------------------------------------------------------------------------------------------------
				buffer.WriteString("\tQuery Prepare Exec Stage:\n")
				fmt.Fprintf(buffer, "\t\t- CPU Time: %dns \n", diagnosticExclusiveNS(gblStats.ScopePrepareTimeConsumed+statsInfo.PrepareRunStage.CompilePreRunOnceDuration, statsInfo.PrepareRunStage.CompilePreRunOnceWaitLock))
				fmt.Fprintf(buffer, "\t\t- CompilePreRunOnce Duration: %dns \n", statsInfo.PrepareRunStage.CompilePreRunOnceDuration)
				fmt.Fprintf(buffer, "\t\t- PreRunOnce WaitLock: %dns \n", statsInfo.PrepareRunStage.CompilePreRunOnceWaitLock)
				fmt.Fprintf(buffer, "\t\t- ScopePrepareTimeConsumed: %dns \n", gblStats.ScopePrepareTimeConsumed)
				fmt.Fprintf(buffer, "\t\t- BuildReader Duration: %dns \n", statsInfo.PrepareRunStage.BuildReaderDuration)
				fmt.Fprintf(buffer, "\t\t- S3List:%d, S3Head:%d, S3Put:%d, S3Get:%d, S3Delete:%d, S3DeleteMul:%d\n",
					statsInfo.PrepareRunStage.ScopePrepareS3Request.List,
					statsInfo.PrepareRunStage.ScopePrepareS3Request.Head,
					statsInfo.PrepareRunStage.ScopePrepareS3Request.Put,
					statsInfo.PrepareRunStage.ScopePrepareS3Request.Get,
					statsInfo.PrepareRunStage.ScopePrepareS3Request.Delete,
					statsInfo.PrepareRunStage.ScopePrepareS3Request.DeleteMul,
				)

				//-------------------------------------------------------------------------------------------------------
				buffer.WriteString("\tQuery Execution Stage:\n")
				fmt.Fprintf(buffer, "\t\t- CPU Time: %dns \n", gblStats.OperatorTimeConsumed)
				fmt.Fprintf(buffer, "\t\t- S3List:%d, S3Head:%d, S3Put:%d, S3Get:%d, S3Delete:%d, S3DeleteMul:%d\n",
					gblStats.S3ListRequest,
					gblStats.S3HeadRequest,
					gblStats.S3PutRequest,
					gblStats.S3GetRequest,
					gblStats.S3DeleteRequest,
					gblStats.S3DeleteMultiRequest,
				)

				fmt.Fprintf(buffer, "\t\t- MemoryUsage: %dB,  SpillSize: %dB,  DiskI/O: %dB,  NewWorkI/O:%dB\n",
					gblStats.MemorySize,
					gblStats.SpillSize,
					gblStats.DiskIOSize,
					gblStats.NetWorkSize,
				)
			}
			//-------------------------------------------------------------------------------------------------------
			buffer.WriteString("Physical Plan Deployment:")
		}
	}
}

func diagnosticExclusiveNS(wall, wait int64) uint64 {
	if wall < 0 || wait < 0 {
		return 0
	}
	active, _ := resource.ExclusiveActive(uint64(wall), uint64(wait), 0)
	return active
}

func explainScopes(scopes []*Scope, gap int, rmp map[*process.WaitRegister]int, option *ExplainOption, buffer *bytes.Buffer) {
	for i := range scopes {
		explainSingleScope(scopes[i], i, gap, rmp, option, buffer)
	}
}

// explainSingleScope generates and outputs a string representation of a single Scope.
// It includes header information of Scope, data source information, and pipeline tree information.
// In addition, it recursively displays information from any PreScopes.
func explainSingleScope(scope *Scope, index int, gap int, rmp map[*process.WaitRegister]int, option *ExplainOption, buffer *bytes.Buffer) {
	gapNextLine(gap, buffer)

	// Scope Header
	receiverStr := "nil"
	if scope.Proc != nil {
		receiverStr = getReceiverStr(scope, scope.Proc.Reg.MergeReceivers, rmp)
	}

	if option.Verbose || option.Analyze {
		fmt.Fprintf(buffer, "Scope %d (Magic: %s, addr:%v, mcpu: %v, Receiver: %s)", index+1, magicShow(scope.Magic), scope.NodeInfo.Addr, scope.NodeInfo.Mcpu, receiverStr)
		if scope.ScopeAnalyzer != nil {
			fmt.Fprintf(buffer, " PrepareTimeConsumed: %dns", scope.ScopeAnalyzer.TimeConsumed)
		} else {
			buffer.WriteString(" PrepareTimeConsumed: 0ns")
		}
	} else {
		fmt.Fprintf(buffer, "Scope %d (Magic: %s, mcpu: %v, Receiver: %s)", index+1, magicShow(scope.Magic), scope.NodeInfo.Mcpu, receiverStr)
	}

	// Scope DataSource
	if scope.DataSource != nil {
		gapNextLine(gap, buffer)
		fmt.Fprintf(buffer, "  DataSource: %s", showDataSource(scope.DataSource))
	}

	if scope.RootOp != nil {
		gapNextLine(gap, buffer)
		prefixStr := addGap(gap) + "         "
		explainPipeline(scope.RootOp, prefixStr, true, true, rmp, option, buffer)
	}

	if len(scope.PreScopes) > 0 {
		gapNextLine(gap, buffer)
		buffer.WriteString("  PreScopes: {")
		for i := range scope.PreScopes {
			explainSingleScope(scope.PreScopes[i], i, gap+4, rmp, option, buffer)
		}
		gapNextLine(gap, buffer)
		buffer.WriteString("  }")
	}
}

func explainPipeline(node vm.Operator, prefix string, isRoot bool, isTail bool, mp map[*process.WaitRegister]int, option *ExplainOption, buffer *bytes.Buffer) {
	if node == nil {
		return
	}

	name, ok := debugInstructionNames[node.OpType()]
	if !ok {
		name = "unknown"
	}

	analyzeStr := ""
	if option.Verbose {
		analyzeStr = fmt.Sprintf("(idx:%v, isFirst:%v, isLast:%v)",
			node.GetOperatorBase().Idx,
			node.GetOperatorBase().IsFirst,
			node.GetOperatorBase().IsLast)
	}
	if option.Analyze {
		if node.GetOperatorBase().OpAnalyzer != nil && node.GetOperatorBase().OpAnalyzer.GetOpStats() != nil {
			analyzeStr += node.GetOperatorBase().OpAnalyzer.GetOpStats().String()
		}
	}

	// Write to the current node
	if isRoot {
		headPrefix := "  Pipeline: └── "
		fmt.Fprintf(buffer, "%s%s%s", headPrefix, name, analyzeStr)
		hanldeTailNodeReceiver(node, mp, buffer)
		buffer.WriteString("\n")
		// Ensure that child nodes are properly indented
		prefix += "   "
	} else {
		if isTail {
			fmt.Fprintf(buffer, "%s└── %s%s", prefix, name, analyzeStr)
			hanldeTailNodeReceiver(node, mp, buffer)
			buffer.WriteString("\n")
		} else {
			fmt.Fprintf(buffer, "%s├── %s%s\n", prefix, name, analyzeStr)
		}
	}

	// Calculate new prefix
	newPrefix := prefix
	if isTail {
		newPrefix += "    "
	} else {
		newPrefix += "│   "
	}

	// Write to child node
	for i := 0; i < len(node.GetOperatorBase().Children); i++ {
		isLast := i == len(node.GetOperatorBase().Children)-1
		explainPipeline(node.GetOperatorBase().GetChildren(i), newPrefix, false, isLast, mp, option, buffer)
	}

	if isRoot {
		trimLastNewline(buffer)
	}
}
