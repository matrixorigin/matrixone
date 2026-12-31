// Copyright 2021 Matrix Origin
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
	"context"
	"maps"
	"net"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/cnservice/cnclient"
	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	commonutil "github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	indexplugin "github.com/matrixorigin/matrixone/pkg/indexplugin"
	searchplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/search"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	pbpipeline "github.com/matrixorigin/matrixone/pkg/pb/pipeline"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/connector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/dispatch"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/filter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/group"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/merge"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/mergetop"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/output"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/shuffle"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/table_scan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/timewin"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/top"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/unionall"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/vectorscan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/window"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
	metricv2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/pipeline"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/panjf2000/ants/v2"
	"go.uber.org/zap"
)

func newScope(magic magicType) *Scope {
	s := reuse.Alloc[Scope](nil)
	s.Magic = magic
	return s
}

func ReleaseScopes(ss []*Scope) {
	for i := range ss {
		ss[i].release()
	}
}

func (s *Scope) withPlan(pn *plan.Plan) *Scope {
	s.Plan = pn
	return s
}

func (s *Scope) release() {
	if s == nil {
		return
	}
	for i := range s.PreScopes {
		s.PreScopes[i].release()
	}
	vm.HandleAllOp(s.RootOp, func(parentOp vm.Operator, op vm.Operator) error {
		op.Release()
		if parentOp != nil {
			parentOp.GetOperatorBase().SetChild(nil, 0)
		}
		return nil
	})

	reuse.Free[Scope](s, nil)
}

func (s *Scope) Reset(c *Compile) error {
	rejectZeroTemporal, err := util.RejectZeroTemporalWritePolicy(c.proc)
	if err != nil {
		return err
	}
	return s.reset(c, rejectZeroTemporal)
}

func (s *Scope) reset(c *Compile, rejectZeroTemporal bool) error {
	s.releaseParallelGenerations(c)
	if err := refreshZeroTemporalWritePolicy(s.RootOp, rejectZeroTemporal); err != nil {
		return err
	}
	err := s.resetForReuse(c)
	if err != nil {
		return err
	}
	for _, scope := range s.PreScopes {
		if err = scope.reset(c, rejectZeroTemporal); err != nil {
			return err
		}
	}
	return nil
}

// releaseParallelGenerations closes the ownership interval that starts in
// newParallelScope. The trees must remain reachable through PreScopes until
// AnalyzeExecPlan has consumed their physical shape and runtime statistics,
// so the next Compile.Reset is the first safe generation boundary.
func (s *Scope) releaseParallelGenerations(c *Compile) {
	if s == nil || len(s.parallelGenerations) == 0 {
		return
	}
	generations := s.parallelGenerations
	s.parallelGenerations = nil
	for _, generation := range generations {
		if generation == nil {
			continue
		}
		if idx := slices.Index(s.PreScopes, generation); idx >= 0 {
			s.PreScopes = slices.Delete(s.PreScopes, idx, idx+1)
		}
		// Prepared pipeline cleanup intentionally Reset-only. These clones are
		// execution-local rather than reusable templates, so finish their
		// physical ownership before returning them to the reuse pools.
		if c != nil && c.isPrepare {
			generation.freeOperatorsWithOwnProcess()
		}
		generation.release()
	}
}

func (s *Scope) freeOperatorsWithOwnProcess() {
	if s == nil {
		return
	}
	for _, preScope := range s.PreScopes {
		preScope.freeOperatorsWithOwnProcess()
	}
	if s.Proc == nil {
		return
	}
	_ = vm.HandleAllOp(s.RootOp, func(_ vm.Operator, op vm.Operator) error {
		vm.Free(op, s.Proc, false, nil)
		return nil
	})
}

// discardParallelGeneration handles construction failure before a generated
// tree can contribute execution statistics. It removes both ownership links
// and releases the complete tree exactly once.
func (s *Scope) discardParallelGeneration(generation *Scope) {
	if s == nil || generation == nil {
		return
	}
	if idx := slices.Index(s.PreScopes, generation); idx >= 0 {
		s.PreScopes = slices.Delete(s.PreScopes, idx, idx+1)
	}
	if idx := slices.Index(s.parallelGenerations, generation); idx >= 0 {
		s.parallelGenerations = slices.Delete(s.parallelGenerations, idx, idx+1)
	}
	generation.release()
}

type zeroTemporalWritePolicySetter interface {
	SetRejectZeroTemporal(bool)
}

func refreshZeroTemporalWritePolicy(root vm.Operator, reject bool) error {
	if root == nil {
		return nil
	}
	return vm.HandleAllOp(root, func(_ vm.Operator, op vm.Operator) error {
		if setter, ok := op.(zeroTemporalWritePolicySetter); ok {
			setter.SetRejectZeroTemporal(reject)
		}
		return nil
	})
}

func refreshGroupConcatMaxLen(
	scopes []*Scope,
	proc *process.Process,
	preparedFloor uint64,
) error {
	var maxLen uint64
	resolved := false
	visited := make(map[*Scope]struct{})

	var refreshScope func(*Scope) error
	refreshScope = func(scope *Scope) error {
		if scope == nil {
			return nil
		}
		if _, ok := visited[scope]; ok {
			return nil
		}
		visited[scope] = struct{}{}

		if err := vm.HandleAllOp(scope.RootOp, func(_ vm.Operator, op vm.Operator) error {
			var aggregates []aggexec.AggFuncExecExpression
			switch arg := op.(type) {
			case *group.Group:
				aggregates = arg.Aggs
			case *group.MergeGroup:
				aggregates = arg.Aggs
			case *window.Window:
				aggregates = arg.Aggs
			case *timewin.TimeWin:
				aggregates = arg.Aggs
			}
			for i := range aggregates {
				if aggregates[i].GetAggID() != aggexec.AggIdOfGroupConcat {
					continue
				}
				if err := refreshGroupConcatExprMaxLen(&aggregates[i], proc, &maxLen, &resolved, preparedFloor); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return err
		}

		for _, preScope := range scope.PreScopes {
			if err := refreshScope(preScope); err != nil {
				return err
			}
		}
		return nil
	}

	for _, scope := range scopes {
		if err := refreshScope(scope); err != nil {
			return err
		}
	}
	return nil
}

func refreshGroupConcatExprMaxLen(
	agg *aggexec.AggFuncExecExpression,
	proc *process.Process,
	maxLen *uint64,
	resolved *bool,
	preparedFloor uint64,
) error {
	if !*resolved {
		value, err := resolveVariableOrDefault(proc, "group_concat_max_len", true, false)
		if err != nil {
			return err
		}
		sessionMaxLen, ok := groupConcatMaxLenAsUint64(value)
		if !ok {
			return moerr.NewInternalErrorNoCtxf(
				"group_concat_max_len has invalid value %v", value)
		}
		*maxLen = sessionMaxLen
		*resolved = true
	}
	agg.SetExtraConfig(aggexec.RefreshGroupConcatConfigMaxLen(agg.GetExtraConfig(), max(*maxLen, preparedFloor)))
	return nil
}

func (s *Scope) resetForReuse(c *Compile) (err error) {
	s.resourceExecutedLocally = false
	s.buildFailed = false

	if err = vm.HandleAllOp(s.RootOp, func(parentOp vm.Operator, op vm.Operator) error {
		switch op := op.(type) {
		case *output.Output:
			op.Func = c.resultWriter()
		case *group.MergeGroup:
			// A scan fallback on the next snapshot may not install new partials.
			op.PartialResults = nil
			op.PartialResultTypes = nil
		}
		return nil
	}); err != nil {
		return err
	}

	if s.DataSource != nil && !s.DataSource.isConst {
		s.DataSource.R = nil
		s.DataSource.remoteBlockFilters = nil
	}

	// The previous execution's cleanup delivered terminal signals into this
	// scope's pipeline edges and marked them done (doneClosed/endRecorded).
	// A done edge silently rejects both data and End signals, so a reused
	// pipeline would leave its receivers waiting forever. Clear the terminal
	// state so the edges can carry the next execution's signals.
	// See: https://github.com/matrixorigin/matrixone/issues/25614
	if s.Proc != nil {
		s.Proc.CopyPlanSnapshotFrom(c.proc)
		s.Proc.CopyStringShuffleHashAlgorithmFrom(c.proc)
		for _, reg := range s.Proc.Reg.MergeReceivers {
			reg.ResetTerminalStateForReuse()
		}
	}

	if s.ScopeAnalyzer != nil {
		s.ScopeAnalyzer.Reset()
	}

	// Reset StarCount cache so next run re-executes StarCount with new snapshot.
	s.StarCountOnly = false

	return nil
}

func (s *Scope) initDataSource(c *Compile) (err error) {
	if s.DataSource == nil || s.DataSource.isConst {
		return nil
	}

	if s.DataSource.node != nil && s.DataSource.node.NodeType == plan.Node_INDEX_SEARCH_SCAN {
		return c.compileIndexSearchScanDataSource(s)
	}
	return c.compileTableScanDataSource(s)
}

// Run read data from storage engine and run the instructions of scope.
// Note: The prepare time for executing the `scope`.`Run()` method is very short, and no statistics are done
func (s *Scope) Run(c *Compile) (err error) {
	if s.ScopeAnalyzer == nil {
		s.ScopeAnalyzer = NewScopeAnalyzer()
	}
	s.ScopeAnalyzer.Start()
	defer s.ScopeAnalyzer.Stop()

	var p *pipeline.Pipeline
	defer func() {
		if e := recover(); e != nil {
			err = moerr.ConvertPanic(s.Proc.Ctx, e)
			c.proc.Error(c.proc.Ctx, "panic in scope run",
				zap.String("sql", commonutil.Abbreviate(c.sql, 500)),
				zap.String("error", err.Error()))
		}
		err, _ = process.NormalizePipelineRunError(err, s.Proc.Ctx, scopeRunQueryContext(s.Proc))
		err = resolveSenderPipelineError(s, err)
		if p != nil {
			p.Cleanup(s.Proc, err != nil, c.isPrepare, err)
			// The pipeline owns and closes the execution reader. A prepared
			// scope is retained for reuse, so do not keep its closed reader
			// (and the reader's snapshot) reachable until the next EXECUTE.
			if s.DataSource != nil && !s.DataSource.isConst {
				s.DataSource.R = nil
			}
		}
	}()

	if s.RootOp == nil {
		//s.ScopeAnalyzer.Stop()
		// it's a fake scope
		return nil
	}

	if s.DataSource == nil {
		s.ScopeAnalyzer.Stop()
		p = pipeline.NewMerge(s.RootOp)
		p.SkipGlobalMarkFailed = s.recursiveProducer != nil
		_, err = p.Run(s.Proc)
	} else {
		id := uint64(0)
		if s.DataSource.TableDef != nil {
			id = s.DataSource.TableDef.TblId
		}
		if id == 0 {
			id = uint64(s.DataSource.node.GetObjRef().GetObj())
		}
		p = pipeline.New(id, s.DataSource.Attributes, s.RootOp)
		p.SkipGlobalMarkFailed = s.recursiveProducer != nil
		if s.DataSource.isConst {
			s.ScopeAnalyzer.Stop()
			_, err = p.Run(s.Proc)
		} else {
			if s.DataSource.R == nil {
				s.NodeInfo.Data = readutil.BuildEmptyRelData()
				stats := statistic.StatsInfoFromContext(c.proc.GetTopContext())

				buildStart := time.Now()
				readers, _, err := s.buildReaders(c)
				stats.AddBuildReaderTimeConsumption(time.Since(buildStart))
				if err != nil {
					return err
				}

				s.DataSource.R = readers[0]
				s.DataSource.R.SetOrderBy(s.DataSource.OrderBy)
				s.DataSource.R.SetIndexParam(s.DataSource.readerIndexParam())
			}

			var tag int32
			if len(s.DataSource.RecvMsgList) > 0 {
				tag = s.DataSource.RecvMsgList[0].MsgTag
			}
			if ts, ok := vm.GetLeafOp(s.RootOp).(*table_scan.TableScan); ok {
				ts.ReadPolicy = scanReadPolicy(s.DataSource.node)
				ts.PreferSmallExtentReads = c.IsTpQuery() && c.lockingReadPlan
				ts.DictOutput = scanDictOutput(ts, vm.GetLeafOpParent(nil, s.RootOp))
			}
			s.ScopeAnalyzer.Stop()
			_, err = p.RunWithReader(s.DataSource.R, tag, s.Proc)
		}
	}
	return err
}

// scanDictOutput reports whether the scan may pass dictionary-coded columns
// up coded: its parent is a group that reads each of them through the
// dictionary, and the scan outputs its columns as they are read.
func scanDictOutput(ts *table_scan.TableScan, parent vm.Operator) bool {
	g, ok := parent.(*group.Group)
	if !ok || g == nil {
		return false
	}
	for _, e := range ts.ProjectList {
		if e.GetCol() == nil {
			return false
		}
	}
	return g.ReadsDictInput()
}

// scanReadPolicy returns the fileservice policy bits a table scan adds to its reads: the
// planner's read policy, or for an IVF-Flat entries table an index-file object read, which
// reads whole objects into the index-file cache instead of column ranges.
func scanReadPolicy(node *plan.Node) fileservice.Policy {
	policy := fileservice.Policy(node.GetReadPolicy())
	if node.GetTableDef().GetTableType() == catalog.SystemSI_IVFFLAT_TblType_Entries {
		policy &^= fileservice.ColumnPrefetch | fileservice.SkipFullFilePreloads
		policy |= fileservice.IndexFileObject
	}
	return policy
}

func (s *Scope) FreeOperator(c *Compile) {
	for _, scope := range s.PreScopes {
		scope.FreeOperator(c)
	}

	vm.HandleAllOp(s.RootOp, func(aprentOp vm.Operator, op vm.Operator) error {
		vm.Free(op, c.proc, false, nil)
		return nil
	})
}

func (s *Scope) InitAllDataSource(c *Compile) error {
	err := s.initDataSource(c)
	if err != nil {
		return err
	}
	if s.LazyPreScopes {
		return nil
	}
	for _, scope := range s.PreScopes {
		err := scope.InitAllDataSource(c)
		if err != nil {
			return err
		}
	}
	return nil
}

// initLazyPreScope leaves ordinary branches with their Compile.Run-owned state.
func (s *Scope) initLazyPreScope(branch *Scope, c *Compile) error {
	if !s.LazyPreScopes {
		return nil
	}
	return branch.InitAllDataSource(c)
}

func (s *Scope) SetOperatorInfoRecursively(cb func() int32) {
	vm.HandleAllOp(s.RootOp, func(parentOp vm.Operator, op vm.Operator) error {
		opBase := op.GetOperatorBase()
		opBase.SetCnAddr(s.NodeInfo.Addr)
		opBase.SetOperatorID(cb())
		opBase.SetParalleID(0)
		opBase.SetMaxParallel(1)
		return nil
	})

	for _, scope := range s.PreScopes {
		scope.SetOperatorInfoRecursively(cb)
	}
}

// MergeRun
// case 1 :
//
//	specific run for Tp query without merge operator.
//
// case 2 :
//
//	normal merge run.
//	1. start n goroutines from pool to run the pre-scope.
//	2. send notify message to remote node for its data producer.
//	3. run itself.
//	4. listen to all running pipelines, once any error occurs, stop the NormalMergeRun asap.
type sequentialBranchStarter interface {
	SetBranchStarter(func(int) error)
	ClearBranchStarter()
}

// 自适应候选在完整 Run/RemoteRun 清理后才能发布或切换，且由 Call 启动首分支。
type sequentialBranchLifecycle interface {
	sequentialBranchStarter
	SetBranchWaiter(func(int) error)
	ClearBranchWaiter()
	DeferFirstBranch() bool
}

func installSequentialBranchStarter(root vm.Operator, start, wait func(int) error) (func(), bool, error) {
	var target sequentialBranchStarter
	err := vm.HandleAllOp(root, func(_ vm.Operator, op vm.Operator) error {
		// Parallel inputs and flattened unions retain pass-through UNION ALL
		// markers for projection/analysis. They do not own pre-scope activation.
		if u, ok := op.(*unionall.UnionAll); ok && u.SequentialBranches <= 1 {
			return nil
		}
		candidate, ok := op.(sequentialBranchStarter)
		if !ok {
			return nil
		}
		if target != nil {
			return moerr.NewInternalErrorNoCtx(
				"lazy scope contains multiple branch starters")
		}
		target = candidate
		return nil
	})
	if err != nil {
		return nil, false, err
	}
	if target == nil {
		return nil, false, moerr.NewInternalErrorNoCtx(
			"lazy scope has no branch starter")
	}
	if lifecycle, ok := target.(sequentialBranchLifecycle); ok {
		if wait == nil {
			return nil, false, moerr.NewInternalErrorNoCtx("lazy scope has no branch completion barrier")
		}
		lifecycle.SetBranchStarter(start)
		lifecycle.SetBranchWaiter(wait)
		return func() {
			lifecycle.ClearBranchStarter()
			lifecycle.ClearBranchWaiter()
		}, lifecycle.DeferFirstBranch(), nil
	}
	target.SetBranchStarter(start)
	return target.ClearBranchStarter, false, nil
}

func (s *Scope) MergeRun(c *Compile) (err error) {
	if s.ScopeAnalyzer == nil {
		s.ScopeAnalyzer = NewScopeAnalyzer()
	}
	s.ScopeAnalyzer.Start()
	defer s.ScopeAnalyzer.Stop()

	// specific case.
	if c.IsTpQuery() && !c.hasMergeOp && !s.ConcurrentPreScopes && !s.LazyPreScopes {
		for i := len(s.PreScopes) - 1; i >= 0; i-- {
			err := s.PreScopes[i].MergeRun(c)
			if err != nil {
				return s.cancelMergeSiblingsOnError(err)
			}
		}
		return s.cancelMergeSiblingsOnError(s.ParallelRun(c))
	}

	// Merge Run normally.
	var wg sync.WaitGroup
	preScopeResultReceiveChan := make(chan scopeRunResult, len(s.PreScopes))
	startedPreScopeCount := 0
	probeErrs := newProbeErrors(s, c.addr)
	defer probeErrs.release()
	// Which scopes read a running sink is read here, before any of them runs:
	// a running scope changes its own topology, so it must not be walked later.
	readsSink := readsLiveSink(s)
	var branchReadsSink []bool
	if s.LazyPreScopes {
		branchReadsSink = make([]bool, len(s.PreScopes))
		for i, branch := range s.PreScopes {
			branchReadsSink[i] = readsLiveSink(branch)
		}
	}
	var buildFailed atomic.Bool
	claimedPreScopes := make([]bool, len(s.PreScopes))
	// 与聚合结果 channel 分开，wait 不偷取 MergeRun 的最终错误证据。
	var completions []*lazyBranchCompletion
	if s.LazyPreScopes {
		completions = make([]*lazyBranchCompletion, len(s.PreScopes))
		for i := range completions {
			completions[i] = newLazyBranchCompletion()
		}
	}
	publishPreScopeResult := func(i int, result scopeRunResult) {
		preScopeResultReceiveChan <- result
		if completions != nil {
			completions[i].finish(result)
		}
	}
	waitPreScope := func(i int) error {
		if i < 0 || i >= len(completions) || !claimedPreScopes[i] {
			return moerr.NewInternalErrorNoCtx("invalid lazy branch completion wait")
		}
		return completions[i].wait(s.Proc.Ctx)
	}

	startPreScope := func(i int) error {
		if i < 0 || i >= len(s.PreScopes) || claimedPreScopes[i] {
			return moerr.NewInternalErrorNoCtx("invalid lazy union all branch activation")
		}
		scope := s.PreScopes[i]
		if cause := context.Cause(s.Proc.Ctx); cause != nil {
			// The union installs this branch's receiver before invoking us. Complete
			// the unsubmitted scope through the ordinary start-failure cleanup so
			// that receiver has a terminal signal to drain.
			claimedPreScopes[i] = true
			cause = cleanUnstartedScopeTree(scope, cause, c.isPrepare, &wg)
			if completions != nil {
				completions[i].finish(newScopeRunResult(cause, scope))
			}
			return cause
		}
		claimedPreScopes[i] = true
		startedPreScopeCount++
		if s.LazyPreScopes {
			assignLazyRemoteGeneration(scope, c.addr)
		}
		// Ordinary branches were initialized serially by Compile.Run. Repeating
		// initialization here would rebuild DOP clones' filters concurrently.
		if initErr := s.initLazyPreScope(scope, c); initErr != nil {
			initErr = cleanScopeTreeWithStartFail(scope, initErr, c.isPrepare)
			s.cancelStepsOnError(c, readsSink, initErr)
			publishPreScopeResult(i, newScopeRunResult(initErr, scope))
			return initErr
		}
		wg.Add(1)

		submitPreScope := ants.Submit(
			func() {
				defer wg.Done()

				var err error
				switch scope.Magic {
				case Normal:
					err = scope.Run(c)
				case Merge, MergeInsert:
					err = scope.MergeRun(c)
				case Remote:
					err = scope.RemoteRun(c)
				default:
					err = moerr.NewInternalErrorf(c.proc.Ctx, "unexpected scope Magic %d", scope.Magic)
					err = cleanScopeTreeWithStartFail(scope, err, c.isPrepare)
				}
				if s.isBuildFailure(scope, err, c.addr) {
					buildFailed.Store(true)
				}
				if !probeErrs.hold(scope, err) {
					s.handlePreScopeError(c, scope, readsSink, err)
				}
				publishPreScopeResult(i, newScopeRunResult(err, scope))
			})

		// build routine failed.
		if submitPreScope != nil {
			wg.Done() // this is necessary, because the submitPreScope may panic.
			submitPreScope = cleanScopeTreeWithStartFail(scope, submitPreScope, c.isPrepare)
			s.handlePreScopeError(c, scope, readsSink, submitPreScope)
			publishPreScopeResult(i, newScopeRunResult(submitPreScope, scope))
		}
		return submitPreScope
	}

	// step 1.
	retireUnstarted := func() {}
	if s.LazyPreScopes {
		if len(s.PreScopes) < 2 || len(s.RemoteReceivRegInfos) != 0 {
			err = moerr.NewInternalErrorNoCtx("invalid lazy union all scope topology")
			err = cleanScopeTreeWithStartFail(s, err, c.isPrepare)
			return err
		}
		clearStarter, deferFirst, installErr := installSequentialBranchStarter(s.RootOp, startPreScope, waitPreScope)
		if installErr != nil {
			installErr = cleanScopeTreeWithStartFail(s, installErr, c.isPrepare)
			return installErr
		}
		defer clearStarter()
		retireUnstarted = func() {
			cause := context.Cause(s.Proc.Ctx)
			if cause == nil {
				cause = context.Canceled
			}
			readers := &wg
			if err != nil && !process.IsPipelineCancellationError(err) {
				readers = nil // a branch failed after the stop
			}
			defer wg.Wait()
			for i := range claimedPreScopes {
				if !claimedPreScopes[i] {
					claimedPreScopes[i] = true
					cleanupErr := cleanUnstartedScopeTree(s.PreScopes[i], cause, c.isPrepare, readers)
					if err == nil && cleanupErr != nil && !process.IsPipelineCancellationError(cleanupErr) {
						err = cleanupErr
					}
				}
			}
		}
		defer retireUnstarted()
		// Submission failures are delivered through the first branch receiver,
		// matching the ordinary MergeRun start-failure protocol.
		if !deferFirst {
			_ = startPreScope(0)
		}
	} else {
		for i, pre := range s.PreScopes {
			if lookup := pre.lookupBuild; lookup != nil {
				// The probe runs on this goroutine. Start and count this
				// branch using the same protocol as the eager builds.
				lookup.StartFullBuild = func() error { return startPreScope(i) }
				defer func() {
					lookup.StartFullBuild = nil
					if !claimedPreScopes[i] {
						cleanUnstartedScopeTree(pre, process.ErrPipelineStopped, c.isPrepare, nil)
					}
				}()
				continue
			}
			_ = startPreScope(i)
		}
	}

	// step 2.
	var notifyMessageResultReceiveChan chan notifyMessageResult
	if len(s.RemoteReceivRegInfos) > 0 {
		notifyMessageResultReceiveChan = make(chan notifyMessageResult, len(s.RemoteReceivRegInfos))
		s.sendNotifyMessage(&wg, notifyMessageResultReceiveChan)
	}

	// step 3.
	var cleanupCtx context.Context
	var cleanupCancel context.CancelFunc
	cleanupContext := func() context.Context {
		if cleanupCtx == nil {
			cleanupCtx, cleanupCancel = newRemoteCleanupContext(s.Proc)
		}
		return cleanupCtx
	}
	defer func() {
		defer func() {
			if cleanupCancel != nil {
				cleanupCancel()
			}
		}()
		// should wait all the notify-message-routine and preScopes done.
		wg.Wait()
		s.buildFailed = buildFailed.Load()
		for range len(preScopeResultReceiveChan) {
			preScopeResultReceiveChan <- probeErrs.resolve(<-preScopeResultReceiveChan)
		}
		if len(notifyMessageResultReceiveChan) > 0 {
			cleanupContext()
		}
		err = c.collectMergeRunResults(
			s.Proc,
			newScopeRunResult(err, s),
			preScopeResultReceiveChan,
			notifyMessageResultReceiveChan,
			cleanupCtx)
	}()

	remoteScopeCount := len(s.RemoteReceivRegInfos)

	err = s.ParallelRun(c)
	if err != nil {
		return s.cancelStepsOnError(c, readsSink, err)
	}
	// Lazy UNION ALL may activate more branches while ParallelRun consumes its
	// input. Count only scopes actually submitted in this execution generation;
	// later branches intentionally remain absent after an early LIMIT stop.
	preScopeCount := startedPreScopeCount
	if s.LazyPreScopes {
		// A started branch that reads a sink returns when the producer ends, which
		// sends to the unstarted branches too. Without such a branch they are
		// retired last: a started one may still fail, and then the producer must
		// not have run on.
		for i := range claimedPreScopes {
			if claimedPreScopes[i] && branchReadsSink[i] {
				retireUnstarted()
				break
			}
		}
	}

	// receive and check error from pre-scopes and remote scopes.
	if remoteScopeCount == 0 {
		for i := 0; i < preScopeCount; i++ {
			result := probeErrs.resolve(<-preScopeResultReceiveChan)
			if err = result.err; err != nil {
				return err
			}
		}
		return nil
	}

	for {
		select {
		case result := <-preScopeResultReceiveChan:
			err := probeErrs.resolve(result).err
			if err != nil {
				return s.cancelStepsOnError(c, readsSink, err)
			}
			preScopeCount--

		case result := <-notifyMessageResultReceiveChan:
			result.clean(s.Proc, cleanupContext())
			if result.err != nil {
				return s.cancelStepsOnError(c, readsSink, result.err)
			}
			remoteScopeCount--
		}

		if preScopeCount == 0 && remoteScopeCount == 0 {
			return nil
		}
	}
}

// collectMergeRunResults consumes results left behind after MergeRun returns
// early. A terminal-signal delivery fallback from the merge pipeline is
// secondary when a producer or remote notifier reports the execution error
// that caused cleanup to race a full pipeline channel.
func (c *Compile) collectMergeRunResults(
	proc *process.Process,
	current scopeRunResult,
	preScopeResults <-chan scopeRunResult,
	notifyResults <-chan notifyMessageResult,
	cleanupCtx context.Context,
) error {
	for len(preScopeResults) > 0 {
		current = c.preferPrimaryScopeResult(current, <-preScopeResults)
	}
	for len(notifyResults) > 0 {
		result := <-notifyResults
		current = c.preferPrimaryScopeResult(current, newScopeRunResultForProcess(result.err, proc))
		result.clean(proc, cleanupCtx)
	}
	return current.err
}

// cancelMergeSiblingsOnError breaks the wait-for cycle between a failed
// pipeline, its sibling goroutines, and remote receiver registration. It must
// run before MergeRun waits for those siblings to exit.
func (s *Scope) cancelMergeSiblingsOnError(err error) error {
	if err != nil && s != nil && s.Proc != nil && s.Proc.Cancel != nil {
		s.Proc.MarkFailed(err)
		s.Proc.Cancel(err)
	}
	return err
}

func (s *Scope) handlePreScopeError(c *Compile, child *Scope, readsSink bool, err error) {
	if err != nil && child != nil && child.preserveParentPrefixOnError {
		if !process.IsPipelineCancellationError(err) {
			child.cancelProducerOnError(err)
		}
		return
	}
	s.cancelStepsOnError(c, readsSink, err)
}

// cancelStepsOnError is cancelMergeSiblingsOnError for a scope that may read what
// another step sends. A reader that was stopped without a failure receives until
// that step ends, and s waits for its readers before it returns err. So the steps
// are canceled here already, and not only when Compile.runOnce gets err: the
// query must not wait for a step, or report its later error instead. Such an err
// always fails the query, because probeErrors holds none next to a running sink.
// readsSink is readsLiveSink(s), read before s started.
func (s *Scope) cancelStepsOnError(c *Compile, readsSink bool, err error) error {
	if err != nil && s.recursiveProducer != nil {
		if !process.IsPipelineCancellationError(err) {
			s.cancelProducerOnError(err)
		} else if s.Proc != nil && s.Proc.Cancel != nil {
			s.Proc.Cancel(err)
		}
		return err
	}
	if err != nil && !process.IsPipelineCancellationError(err) && readsSink {
		for _, root := range c.scopes {
			if root.Proc != nil && root.Proc.Cancel != nil {
				root.Proc.Cancel(err)
			}
		}
	}
	return s.cancelMergeSiblingsOnError(err)
}

// readsRunningSink reports whether m receives what another step of the query
// sends while it runs. Nothing is sent to a reader of a materialized sink.
func readsRunningSink(m *merge.Merge) bool {
	return m.SinkScan && m.MaterializedSource == nil
}

func assignLazyRemoteGeneration(scope *Scope, rootAddress string) {
	counts := collectRemoteFragmentCounts([]*Scope{scope}, rootAddress)
	executionID := uuid.Nil
	if len(counts) > 0 {
		executionID = newRemoteExecutionID()
	}
	var assign func(*Scope)
	assign = func(current *Scope) {
		if current == nil {
			return
		}
		if current.Magic == Remote {
			current.lazyRemoteFragmentCounts = maps.Clone(counts)
			current.lazyRemoteExecutionID = executionID
		}
		for _, pre := range current.PreScopes {
			assign(pre)
		}
	}
	assign(scope)
}

// cleanScopeTreeWithStartFail retires a scope tree that was never submitted.
// Its input producers (including DOP clones and remote notifiers) may never
// exist. Disable input waits, but still reset every operator to release owned
// resources and publish the actual outcome to the containing scope's consumers.
func cleanScopeTreeWithStartFail(sp *Scope, fail error, isPrepare bool) error {
	return cleanUnstartedScopeTree(sp, fail, isPrepare, nil)
}

// cleanUnstartedScopeTree is cleanScopeTreeWithStartFail for a tree that may have
// been stopped without a failure. A sink scan in it, such as a reader of a
// recursive CTE, has a producer that exists and is not stopped with the tree: it
// runs in another step of the query and would block for good on an edge that
// nobody reads. So after such a stop the scan's scope is cleaned like one that
// had started, which receives until the producer ends. That runs in readers,
// because readers of one producer have to receive at the same time. After a
// failure the query cancels the producer, and nothing is received.
func cleanUnstartedScopeTree(sp *Scope, fail error, isPrepare bool, readers *sync.WaitGroup) error {
	if sp == nil {
		return fail
	}
	if fail == process.ErrPipelineStopped {
		fail = nil
		if sp.Proc != nil && sp.Proc.Base != nil {
			fail = sp.Proc.GetQueryContextError()
		}
	}
	result := fail
	for _, preScope := range sp.PreScopes {
		childErr := cleanUnstartedScopeTree(preScope, fail, isPrepare, readers)
		if result == nil && childErr != nil && !process.IsPipelineCancellationError(childErr) {
			result = childErr
		}
	}
	fail = resolveSenderPipelineError(sp, result)
	receives := false
	_ = vm.HandleAllOp(sp.RootOp, func(_ vm.Operator, op vm.Operator) error {
		if m, ok := op.(*merge.Merge); ok {
			if readers != nil && fail == nil && readsRunningSink(m) {
				receives = true
				return m.Prepare(sp.Proc)
			}
			m.DisableReceiverWaitForStartFailure(sp.Proc)
		}
		return nil
	})
	if fail == nil {
		sp.publishUnstartedOutputEnds()
	}
	p := pipeline.New(0, nil, sp.RootOp)
	p.SkipGlobalMarkFailed = sp.recursiveProducer != nil
	if receives {
		readers.Go(func() { p.Cleanup(sp.Proc, false, isPrepare, nil) })
	} else {
		p.Cleanup(sp.Proc, fail != nil, isPrepare, fail)
	}
	return fail
}

// An owned local exchange sits immediately below its Dispatch. Resolve its
// pool outcome before the sender publishes a terminal signal and before the
// scope result is collected. Query-level cancellation remains authoritative.
func resolveSenderPipelineError(s *Scope, err error) error {
	if s == nil || s.Proc == nil || s.Proc.Base == nil {
		return err
	}
	sender, ok := s.RootOp.(*dispatch.Dispatch)
	if !ok || sender.GetOperatorBase().NumChildren() != 1 {
		return err
	}
	router, ok := sender.GetOperatorBase().GetChildren(0).(*shuffle.Shuffle)
	if !ok || !router.OwnedOutput {
		return err
	}
	if s.Proc.GetQueryContextError() != nil {
		return err
	}
	return router.ResolvePipelineError(err)
}

// The original sender's Reset publishes one End. Before DOP workers exist,
// their remaining output obligations still belong to this scope. Retire only
// its share: a shared edge may also contain live siblings, while ordered gathers
// and remote handoffs expose just one output even with a larger scan DOP.
func (s *Scope) publishUnstartedOutputEnds() {
	if s.NodeInfo.Mcpu <= 1 {
		return
	}
	publish := func(reg *process.WaitRegister) {
		if reg == nil {
			return
		}
		count := min(s.NodeInfo.Mcpu, max(1, reg.NilBatchCnt))
		for i := 1; i < count; i++ {
			reg.PublishTerminal(process.NewEndSignal())
		}
	}
	switch root := s.RootOp.(type) {
	case *connector.Connector:
		publish(root.Reg)
	case *dispatch.Dispatch:
		if root.MaterializedSource == nil {
			for _, reg := range root.LocalRegs {
				publish(reg)
			}
		}
	}
}

// finalizeRemoteResult retains late producer failures after local terminals have
// been published. A remote Merge may itself wait for those terminals during
// cleanup, so waiting before releasing local consumers creates a wait cycle.
// MergeRun joins these results before the statement can report success.
func finalizeRemoteResult(err error, sender *messageSenderOnClient) error {
	if err != nil {
		return err
	}
	if sender != nil {
		if terminalErr := sender.waitingTheStopResponse(context.Background()); terminalErr != nil {
			return process.MarkPipelineFailure(terminalErr)
		}
	}
	return nil
}

// RemoteRun send the scope to a remote node for execution.
func (s *Scope) RemoteRun(c *Compile) error {
	s.resourceExecutedLocally = false

	if s.ScopeAnalyzer == nil {
		s.ScopeAnalyzer = NewScopeAnalyzer()
	}
	s.ScopeAnalyzer.Start()
	defer s.ScopeAnalyzer.Stop()

	if err := validateRemoteRunAddress(s.NodeInfo.Addr, c.addr); err != nil {
		return s.failRemoteRunBeforeStart(c, err)
	}
	if s.ipAddrMatch(c.addr) {
		return s.MergeRun(c)
	}
	if err := s.holdAnyCannotRemoteOperator(); err != nil {
		return s.failRemoteRunBeforeStart(c, err)
	}

	if !checkPipelineStandaloneExecutableAtRemote(s) {
		return s.failRemoteRunBeforeStart(c, moerr.NewInternalErrorNoCtxf(
			"remote pipeline for CN %q is not standalone executable", s.NodeInfo.Addr))
	}
	runtime.ServiceRuntime(s.Proc.GetService()).Logger().
		Debug("remote run pipeline",
			zap.String("local-address", c.addr),
			zap.String("remote-address", s.NodeInfo.Addr))

	p := pipeline.New(0, nil, s.RootOp)
	sender, err := s.remoteRun(c)
	runErr, _ := process.NormalizePipelineRunError(err, s.Proc.Ctx, scopeRunQueryContext(s.Proc))
	// Publish the immediate outcome before waiting for remote cleanup or
	// canceling this scope. Consumers can participate in that cleanup; late
	// failures remain in the joined scope result below.
	p.CleanRootOperator(s.Proc, runErr != nil, c.isPrepare, runErr)
	runErr = finalizeRemoteResult(runErr, sender)
	if runErr != nil && s.Proc.Cancel != nil {
		s.Proc.Cancel(runErr)
	}

	// sender should be closed after cleanup (tell the children-pipeline that query was done).
	if sender != nil {
		cleanupCtx, cancel := newRemoteCleanupContext(s.Proc)
		defer cancel()
		sender.close(cleanupCtx)
	}
	return runErr
}

func (s *Scope) failRemoteRunBeforeStart(c *Compile, err error) error {
	if c != nil && c.proc != nil && c.proc.Cancel != nil {
		c.proc.Cancel(err)
	}
	return cleanScopeTreeWithStartFail(s, err, c.isPrepare)
}

func validateRemoteRunAddress(scopeAddr, localAddr string) error {
	if scopeAddr == "" || scopeAddr == localAddr {
		return nil
	}
	host, port, err := net.SplitHostPort(scopeAddr)
	if err != nil {
		return moerr.NewInternalErrorNoCtxf("malformed remote CN address %q: %v", scopeAddr, err)
	}
	if host == "" {
		return moerr.NewInternalErrorNoCtxf("malformed remote CN address %q: host is empty", scopeAddr)
	}
	portNumber, err := strconv.ParseUint(port, 10, 16)
	if err != nil || portNumber == 0 {
		return moerr.NewInternalErrorNoCtxf("malformed remote CN address %q: invalid port %q", scopeAddr, port)
	}
	return nil
}

const (
	parallelScopeBuildInternalCancel     = "parallel_scope_build_internal_cancel"
	parallelScopeBuildQueryCancel        = "parallel_scope_build_query_cancel"
	parallelScopeBuildCancelWithCause    = "parallel_scope_build_cancel_with_cause"
	parallelScopeBuildUnattributedCancel = "parallel_scope_build_unattributed_cancel"
)

func scopeCancellationContextState(ctx context.Context) (error, error) {
	if ctx == nil {
		return nil, nil
	}
	return ctx.Err(), context.Cause(ctx)
}

func reportParallelScopeBuildCancellation(
	s *Scope,
	rawErr error,
	normalizedErr error,
	normalized bool,
	queryCtx context.Context,
) {
	pipelineErr, pipelineCause := scopeCancellationContextState(s.Proc.Ctx)
	queryErr, queryCause := scopeCancellationContextState(queryCtx)

	key := parallelScopeBuildUnattributedCancel
	switch {
	case queryErr != nil:
		key = parallelScopeBuildQueryCancel
	case normalized && normalizedErr == nil:
		key = parallelScopeBuildInternalCancel
	case normalized:
		key = parallelScopeBuildCancelWithCause
	}

	terminalEvent := process.EventError.String()
	if normalizedErr == nil {
		terminalEvent = process.EventEnd.String()
	}
	queryID := ""
	if s.Proc.Base != nil {
		queryID = s.Proc.QueryId()
	}
	rootOp := ""
	if s.RootOp != nil {
		rootOp = s.RootOp.OpType().String()
	}
	process.WarnPipelineCleanupf(
		s.Proc,
		key,
		"parallel scope build cleanup classified cancellation: classification=%s phase=build_parallel_scope query_id=%s node_id=%s node_addr=%s mcpu=%d root_op=%s normalized=%t terminal=%s raw_err=%v normalized_err=%v pipeline_err=%v pipeline_cause=%v query_err=%v query_cause=%v",
		key,
		queryID,
		s.NodeInfo.Id,
		s.NodeInfo.Addr,
		s.NodeInfo.Mcpu,
		rootOp,
		normalized,
		terminalEvent,
		rawErr,
		normalizedErr,
		pipelineErr,
		pipelineCause,
		queryErr,
		queryCause)
}

// ParallelRun run a pipeline in parallel.
func (s *Scope) ParallelRun(c *Compile) (err error) {
	var parallelScope *Scope

	// Warning: It is possible that an error occurs before the pipeline has executed prepare, triggering
	// defer `pipeline.Cleanup()`, and execute `reset()` and `free()`. If the operator analyzer is not
	// instantiated and there is a statistical operation in reset, a null pointer will occur
	defer func() {
		if e := recover(); e != nil {
			err = moerr.ConvertPanic(s.Proc.Ctx, e)
			c.proc.Error(c.proc.Ctx, "panic in scope run",
				zap.String("sql", commonutil.Abbreviate(c.sql, 500)),
				zap.String("error", err.Error()))
		}

		// if codes run here, it means some error happens during build the parallel scope.
		// we should do clean work for source-scope to avoid receiver hung.
		if parallelScope == nil {
			// ParallelRun owns the source operator until construction publishes a
			// parallel scope. StopSending can cancel the pipeline while reader
			// construction is still in flight, so classify that cancellation at
			// this boundary before cleanup chooses EventEnd versus EventError.
			rawErr := err
			queryCtx := scopeRunQueryContext(s.Proc)
			var normalized bool
			err, normalized = process.NormalizePipelineRunError(
				err,
				s.Proc.Ctx,
				queryCtx,
			)
			err = resolveSenderPipelineError(s, err)
			if process.IsPipelineCancellationError(rawErr) {
				reportParallelScopeBuildCancellation(s, rawErr, err, normalized, queryCtx)
			}
			if err == nil {
				s.publishUnstartedOutputEnds()
			}
			p := pipeline.NewMerge(s.RootOp)
			p.SkipGlobalMarkFailed = s.recursiveProducer != nil
			p.Cleanup(s.Proc, err != nil, c.isPrepare, err)
		}
	}()

	switch {
	// probability 1: it's a JOIN pipeline.
	//case s.IsJoin:
	//parallelScope, err = buildJoinParallelRun(s, c)
	//fmt.Println(DebugShowScopes([]*Scope{parallelScope}))

	// probability 2: it's a LOAD pipeline.
	case s.IsLoad:
		parallelScope, err = buildLoadParallelRun(s, c)

	// probability 3: it's a SCAN pipeline.
	case s.isTableScan():
		parallelScope, err = buildScanParallelRun(s, c)
		//fmt.Println("after scan parallel run", DebugShowScopes([]*Scope{parallelScope}, OldLevel))

	// probability 3: src op is tablefunction
	case s.IsTbFunc:
		parallelScope, err = buildLoadParallelRun(s, c)

	// probability 4: several workers read one materialized sink.
	case s.NodeInfo.Mcpu > 1 && s.materializedSinkScan() != nil:
		parallelScope, err = buildMaterializedScanParallelRun(s, c)

	// others.
	default:
		parallelScope, err = s, nil
	}

	if err != nil {
		return err
	}

	if parallelScope == s {
		//s.ScopeAnalyzer.Stop()
		return parallelScope.Run(c)
	}

	s.ScopeAnalyzer.Stop()
	c.setContextForParallelScope(parallelScope, s.Proc.Ctx, s.Proc.Cancel)
	err = parallelScope.MergeRun(c)
	return err
}

// buildLoadParallelRun deal one case of scope.ParallelRun.
// this function will create a pipeline to load in parallel.
func buildLoadParallelRun(s *Scope, c *Compile) (*Scope, error) {
	ms, ss := newParallelScope(s)
	for i := range ss {
		ss[i].DataSource = &Source{
			isConst: true,
		}
		if err := ss[i].initDataSource(c); err != nil {
			s.discardParallelGeneration(ms)
			return nil, err
		}
	}
	if err := c.attachRuntimeAllocationOwners([]*Scope{ms}); err != nil {
		s.discardParallelGeneration(ms)
		return nil, err
	}
	return ms, nil
}

// buildMaterializedScanParallelRun lets every worker take the next batch of the
// materialized source that no other worker has taken.
func buildMaterializedScanParallelRun(s *Scope, c *Compile) (*Scope, error) {
	scan := s.materializedSinkScan()
	ms, _ := newParallelScope(s)
	if err := c.attachRuntimeAllocationOwners([]*Scope{ms}); err != nil {
		s.discardParallelGeneration(ms)
		return nil, err
	}
	if err := scan.MaterializedSource.ShareReader(scan.MaterializedReaderID, s.NodeInfo.Mcpu); err != nil {
		s.discardParallelGeneration(ms)
		return nil, err
	}
	return ms, nil
}

// buildScanParallelRun deal one case of scope.ParallelRun.
// this function will create a pipeline which will get data from n scan-pipeline and output it as a while to the outside.
// return true if this was just one scan but not mergeScan.
func buildScanParallelRun(s *Scope, c *Compile) (*Scope, error) {
	// Each local or remote reader orders only its own blocks. Its paired Top
	// publishes a local threshold; MergeTop still decides the global result.
	stats := statistic.StatsInfoFromContext(c.proc.GetTopContext())
	buildStart := time.Now()
	defer func() {
		stats.AddBuildReaderTimeConsumption(time.Since(buildStart))
	}()
	readers, cutoffDataSupported, err := s.buildReaders(c)
	if err != nil {
		return nil, err
	}
	orderedReaders := cutoffDataSupported && len(readers) != 0 && len(s.DataSource.RecvMsgList) == 1 && len(s.DataSource.OrderBy) == 1
	for _, reader := range readers {
		reader.SetOrderBy(s.DataSource.OrderBy)
		reader.SetIndexParam(s.DataSource.readerIndexParam())
		if orderedReaders && !readutil.SupportsScanCutoff(reader) {
			orderedReaders = false
		}
	}
	var cutoffTag int32
	if orderedReaders {
		cutoffTag = initScanCutoff(s)
	} else {
		clearScanCutoffs(s.RootOp)
	}
	// only one scan reader, it can just run without any merge.
	if s.NodeInfo.Mcpu == 1 {
		s.DataSource.R = readers[0]
		return s, nil
	}

	ms, ss := newParallelScope(s)
	if cutoffTag != 0 {
		// The clones now own the only execution references. The source tree is
		// retained for reuse/analysis and must not retain a prior generation.
		clearScanCutoffs(s.RootOp)
	}
	for i := range ss {
		recvMsgList := slices.Clone(s.DataSource.RecvMsgList)
		for j := range recvMsgList {
			if recvMsgList[j].MsgType == int32(message.MsgTopValue) && recvMsgList[j].MsgTag != cutoffTag {
				recvMsgList[j].MsgTag += int32(i) << 16
			}
		}

		ss[i].DataSource = &Source{
			R:                  readers[i],
			SchemaName:         s.DataSource.SchemaName,
			RelationName:       s.DataSource.RelationName,
			Attributes:         s.DataSource.Attributes,
			AccountId:          s.DataSource.AccountId,
			node:               s.DataSource.node,
			remoteBlockFilters: s.DataSource.remoteBlockFilters,
			RecvMsgList:        recvMsgList,
		}
	}
	if err := c.attachRuntimeAllocationOwners([]*Scope{ms}); err != nil {
		s.discardParallelGeneration(ms)
		return nil, err
	}

	return ms, nil
}

func (s *Scope) getRelData(c *Compile, blockExprList []*plan.Expr) error {
	rel, db, ctx, err := c.handleDbRelContext(s.DataSource.node, s.IsRemote)
	if err != nil {
		return err
	}
	// The block pruning reads, of object metadata and bloom filters, take the scan's
	// read policy too.
	if policy := scanReadPolicy(s.DataSource.node); policy != 0 {
		ctx = fileservice.WithFileServicePolicy(ctx, fileservice.GetFileServicePolicy(ctx)|policy)
	}

	if s.NodeInfo.CNCNT == 1 {
		rsp := &engine.RangesShuffleParam{
			Node:  s.DataSource.node,
			CNCNT: s.NodeInfo.CNCNT,
			CNIDX: s.NodeInfo.CNIDX,
			Init:  false,
		}
		s.NodeInfo.Data, err = c.expandRanges(
			s.DataSource.node,
			rel,
			db,
			ctx,
			blockExprList,
			engine.Policy_CollectAllData,
			rsp,
			s.DataSource.markKeyRuns)
		if err != nil {
			return err
		}
		if _, ok := s.NodeInfo.Data.(*disttae.CombinedRelData); !ok {
			err = s.aggOptimize(c, rel, ctx)
			if err != nil {
				return err
			}
		}
		// Remote scope decoding intentionally does not carry relation handles.
		// When this scope owns the complete scan, retain the relation opened on
		// the executing CN so buildReaders can consume the in-memory sentinel
		// returned by Policy_CollectAllData instead of stripping it.
		if s.IsRemote {
			s.DataSource.Rel = engine.NewRelationHandle(rel)
		}
		return nil
	}

	//need to shuffle blocks when cncnt>1
	rsp := &engine.RangesShuffleParam{
		Node:              s.DataSource.node,
		CNCNT:             s.NodeInfo.CNCNT,
		CNIDX:             s.NodeInfo.CNIDX,
		ShuffleByObjectID: false,
		Init:              false,
	}
	if !s.IsRemote { // this is local CN
		rsp.IsLocalCN = true
	}

	policyForLocal := localRangesPolicy(s.DataSource.node, s.NodeInfo.CNIDX)
	policyForRemote := engine.DataCollectPolicy(engine.Policy_CollectCommittedPersistedData)

	// local
	if !s.IsRemote {
		s.NodeInfo.Data, err = c.expandRanges(
			s.DataSource.node,
			rel,
			db,
			ctx,
			blockExprList,
			policyForLocal,
			rsp,
			s.DataSource.markKeyRuns,
		)
		return err
	}

	// remote
	var commited engine.RelData
	commited, err = c.expandRanges(
		s.DataSource.node,
		rel,
		db,
		ctx,
		blockExprList,
		policyForRemote,
		rsp,
		false,
	)

	if err == nil {
		tombstones := s.NodeInfo.Data.GetTombstones()
		if err = commited.AttachTombstones(tombstones); err != nil {
			return err
		}
		s.NodeInfo.Data = commited
	}

	return err
}

func localRangesPolicy(node *plan.Node, cnidx int32) engine.DataCollectPolicy {
	return engine.Policy_CollectAllData
}

type receivedRuntimeFilter struct {
	spec   *plan.RuntimeFilterSpec
	expr   *plan.Expr
	filter docfilter.MembershipFilter
	card   uint64
}

func (s *Scope) waitForRuntimeFilters(c *Compile) (out []receivedRuntimeFilter, empty bool, retErr error) {
	var runtimeFilters []receivedRuntimeFilter
	defer func() {
		if retErr != nil || empty || out == nil {
			releaseRuntimeKeyFilters(runtimeFilters)
		}
	}()

	if len(s.DataSource.RuntimeFilterSpecs) > 0 {
		for _, spec := range s.DataSource.RuntimeFilterSpecs {
			msgReceiver := message.NewMessageReceiver([]int32{spec.Tag}, message.AddrBroadCastOnCurrentCN(), c.proc.GetMessageBoard())
			msgs, ctxDone, err := msgReceiver.ReceiveMessage(true, s.Proc.Ctx)
			if err != nil {
				return nil, false, err
			}
			if ctxDone {
				if spec.MustApply {
					if cause := context.Cause(s.Proc.Ctx); cause != nil {
						return nil, false, cause
					}
					return nil, false, moerr.NewInternalErrorf(
						c.proc.Ctx, "required runtime filter %d wait was canceled", spec.Tag)
				}
				return nil, false, nil
			}
			requiredSatisfied := false
			for i := range msgs {
				msg, ok := msgs[i].(message.RuntimeFilterMessage)
				if !ok {
					panic("expect runtime filter message, receive unknown message!")
				}
				if msg.BuildError != nil {
					return nil, false, msg.BuildError.AsError()
				}
				if spec.MustApply && spec.UseMembershipFilter {
					if err := vectorscan.ValidateRequiredMembership(spec, msg); err != nil {
						return nil, false, err
					}
				}
				switch msg.Typ {
				case message.RuntimeFilter_PASS:
					if spec.MustApply {
						return nil, false, moerr.NewInternalErrorf(
							c.proc.Ctx, "required runtime filter %d is unavailable: producer returned PASS", spec.Tag)
					}
					continue
				case message.RuntimeFilter_DROP:
					return nil, true, nil
				case message.RuntimeFilter_IN:
					inExpr := util.MakeInExpr(c.proc.Ctx, spec.Expr, msg.Card, msg.Data, spec.MatchPrefix)
					runtimeFilters = append(runtimeFilters, receivedRuntimeFilter{spec: spec, expr: inExpr})
					requiredSatisfied = true
				case message.RuntimeFilter_MEMBERSHIP:
					if spec.UseMembershipFilter {
						if msg.Filter == nil {
							continue
						}
						filter := docfilter.TryShare(msg.Filter)
						if filter == nil {
							return nil, false, moerr.NewInvalidStateNoCtx("runtime membership filter was released before receipt")
						}
						runtimeFilters = append(runtimeFilters, receivedRuntimeFilter{
							spec:   spec,
							filter: filter,
							card:   uint64(msg.Card),
						})
						requiredSatisfied = true
					}

					// TODO: implement BETWEEN expression
				}
			}
			if spec.MustApply && !requiredSatisfied {
				return nil, false, moerr.NewInternalErrorf(
					c.proc.Ctx, "required runtime filter %d did not provide an exact payload", spec.Tag)
			}
		}
	}

	return runtimeFilters, false, nil
}

func releaseRuntimeKeyFilters(filters []receivedRuntimeFilter) {
	for _, filter := range filters {
		if filter.filter != nil {
			filter.filter.Free()
		}
	}
}

func (s *Scope) handleRuntimeFilters(c *Compile, runtimeFilters []receivedRuntimeFilter) ([]*plan.Expr, error) {
	runtimeInExprList := make([]*plan.Expr, 0, len(runtimeFilters)+len(s.DataSource.BlockFilterList))
	var nonPkFilters, pkFilters []*plan.Expr

	for _, runtimeFilter := range runtimeFilters {
		runtimeInExprList = append(runtimeInExprList, runtimeFilter.expr)
		fn := runtimeFilter.expr.GetF()
		col := fn.Args[0].GetCol()
		if col == nil {
			panic("only support col in runtime filter's left child!")
		}
		if runtimeFilter.spec.NotOnPk {
			nonPkFilters = append(nonPkFilters, runtimeFilter.expr)
		} else {
			pkFilters = append(pkFilters, runtimeFilter.expr)
		}
	}

	// reset filter
	if len(nonPkFilters) > 0 {
		// Phase 2: if the leaf op is TableScan (inline filter path), set RuntimeFilterExprs directly.
		// Otherwise fall back to the legacy Filter operator path.
		leafOp := vm.GetLeafOp(s.RootOp)
		if ts, ok := leafOp.(*table_scan.TableScan); ok {
			ts.RuntimeFilterExprs = nonPkFilters
		} else {
			arg, ok := leafOp.(*filter.Filter)
			if !ok {
				panic("missing instruction for runtime filter!")
			}
			arg.RuntimeFilterExprs = nonPkFilters
		}
	}

	// reset datasource
	if len(pkFilters) > 0 {
		if s.DataSource.FilterExpr != nil {
			pkFilters = append(pkFilters, s.DataSource.FilterExpr)
		}
		s.DataSource.FilterExpr = colexec.RewriteFilterExprList(pkFilters)
	}

	c.filterExprMu.Lock()
	defer c.filterExprMu.Unlock()
	blockFilterList := s.DataSource.BlockFilterList
	if s.IsRemote {
		// Keep the decoded scope as a reusable raw-expression template. Fold IDs
		// belong to this Compile generation and must not be stored back in it.
		blockFilterList = plan2.DeepCopyExprList(blockFilterList)
	}
	for _, e := range blockFilterList {
		// RemoteRun carries the original block-filter expressions so this Compile
		// owns the Fold executors used to expand ranges. A Fold already present on
		// the wire contains a sender-owned executor ID and is therefore invalid.
		if s.IsRemote {
			if plan2.HasFoldValExpr(e) {
				return nil, moerr.NewInternalErrorNoCtx("remote block filter contains a sender-owned Fold value")
			}
			if _, err := plan2.ReplaceFoldExpr(s.Proc, e, &c.filterExprExes); err != nil {
				return nil, err
			}
		}
		err := plan2.EvalFoldExpr(s.Proc, e, &c.filterExprExes)
		if err != nil {
			return nil, err
		}
	}

	if len(runtimeInExprList) == 0 && len(blockFilterList) == 0 {
		return nil, nil
	}
	return append(runtimeInExprList, blockFilterList...), nil
}

// materializedSinkScan is the operator that feeds this pipeline from a
// materialized source, or nil.
func (s *Scope) materializedSinkScan() *merge.Merge {
	if s == nil {
		return nil
	}
	if op, ok := vm.GetLeafOp(s.RootOp).(*merge.Merge); ok && op.MaterializedSource != nil {
		return op
	}
	return nil
}

func (s *Scope) isTableScan() bool {
	if s == nil {
		return false
	}
	_, isTableScan := vm.GetLeafOp(s.RootOp).(*table_scan.TableScan)
	return isTableScan
}

func newParallelScope(s *Scope) (*Scope, []*Scope) {
	if s.NodeInfo.Mcpu == 1 {
		return s, nil
	}

	if op, ok := s.RootOp.(*dispatch.Dispatch); ok {
		if len(op.RemoteRegs) > 0 {
			panic("pipeline end with dispatch should have been merged in multi CN!")
		}
	}
	if ordered, workers, ok := newOrderedTopParallelScope(s); ok {
		return ordered, workers
	}

	// fake scope is used to merge parallel scopes, and do nothing itself
	rs := newScope(Normal)
	rs.Proc = s.Proc.NewContextChildProc(0)
	rs.recursiveProducer = s.recursiveProducer

	parallelScopes := make([]*Scope, s.NodeInfo.Mcpu)
	dupCtx := newOperatorDupContext()
	for i := 0; i < s.NodeInfo.Mcpu; i++ {
		parallelScopes[i] = newScope(Normal)
		parallelScopes[i].NodeInfo = s.NodeInfo
		parallelScopes[i].NodeInfo.Mcpu = 1
		parallelScopes[i].Proc = rs.Proc.NewContextChildProc(0)
		parallelScopes[i].TxnOffset = s.TxnOffset
		parallelScopes[i].recursiveProducer = s.recursiveProducer
		parallelScopes[i].setRootOperator(dupOperatorRecursivelyWithContext(s.RootOp, i, s.NodeInfo.Mcpu, dupCtx))
	}

	rs.PreScopes = parallelScopes
	s.PreScopes = append(s.PreScopes, rs)
	s.parallelGenerations = append(s.parallelGenerations, rs)

	// after parallelScope
	// s(fake)
	//   |_ rs(fake)
	//   |     |_ parallelScpes
	//   |
	//   |_ prescopes
	return rs, parallelScopes
}

// newOrderedTopParallelScope preserves the stream boundary required by a
// distributed MergeTop. Each DOP worker first produces an ordered local Top-K
// stream on its own edge; a single leaf MergeTop consolidates those streams
// before anything is returned to another CN or to the coordinator.
func newOrderedTopParallelScope(s *Scope) (*Scope, []*Scope, bool) {
	var (
		sourceRoot  vm.Operator
		externalReg *process.WaitRegister
		externalOp  *connector.Connector
		topOp       *top.Top
	)
	switch root := s.RootOp.(type) {
	case *top.Top:
		sourceRoot = root
		topOp = root
	case *connector.Connector:
		if root.Reg == nil || root.Reg.NilBatchCnt != 1 || !root.Reg.OrderedStream {
			return nil, nil, false
		}
		if root.GetOperatorBase().NumChildren() != 1 {
			return nil, nil, false
		}
		child, ok := root.GetOperatorBase().GetChildren(0).(*top.Top)
		if !ok {
			return nil, nil, false
		}
		sourceRoot = child
		topOp = child
		externalReg = root.Reg
		externalOp = root
	default:
		return nil, nil, false
	}
	if !topOp.OrderedOutput || !hasMaterializedTopOrderColumns(topOp.Fs) {
		return nil, nil, false
	}

	workerCount := s.NodeInfo.Mcpu
	gather := newScope(Merge)
	gather.ConcurrentPreScopes = true
	gather.NodeInfo = s.NodeInfo
	gather.NodeInfo.Mcpu = 1
	gather.Proc = s.Proc.NewContextChildProc(workerCount)
	gather.TxnOffset = s.TxnOffset
	gather.recursiveProducer = s.recursiveProducer

	workers := make([]*Scope, workerCount)
	dupCtx := newOperatorDupContext()
	for i := 0; i < workerCount; i++ {
		reg := gather.Proc.Reg.MergeReceivers[i]
		reg.ResetForReuse(1, 1)
		reg.OrderedStream = true
		worker := newScope(Normal)
		worker.NodeInfo = s.NodeInfo
		worker.NodeInfo.Mcpu = 1
		worker.Proc = gather.Proc.NewContextChildProc(0)
		worker.TxnOffset = s.TxnOffset
		worker.recursiveProducer = s.recursiveProducer
		workerRoot := dupOperatorRecursivelyWithContext(
			sourceRoot, i, workerCount, dupCtx)
		conn := connector.NewArgument().WithReg(reg)
		conn.SetAnalyzeControl(topOp.GetIdx(), false)
		conn.AppendChild(workerRoot)
		worker.setRootOperator(conn)
		workers[i] = worker
	}

	gatherTop := mergetop.NewArgument().WithLimit(topOp.Limit).WithFs(topOp.Fs).WithOrderedStreams()
	gatherTop.SetAnalyzeControl(topOp.GetIdx(), false)
	if externalReg == nil {
		gather.setRootOperator(gatherTop)
	} else {
		out := connector.NewArgument().WithReg(externalReg)
		out.PreserveQueuedPrefixOnError = externalOp.PreserveQueuedPrefixOnError
		out.SetAnalyzeControl(externalOp.GetIdx(), false)
		out.AppendChild(gatherTop)
		gather.setRootOperator(out)
	}
	gather.PreScopes = workers
	s.PreScopes = append(s.PreScopes, gather)
	s.parallelGenerations = append(s.parallelGenerations, gather)
	return gather, workers, true
}

func (s *Scope) doSetRootOperator(op vm.Operator) {
	if s.RootOp != nil {
		op.AppendChild(s.RootOp)
	}
	s.RootOp = op
}

func (s *Scope) setRootOperator(op vm.Operator) {
	if !s.IsEnd {
		s.doSetRootOperator(op)
	}
}

// the result of sendNotifyMessage routine.
// we set sender here because we need to close the sender after canceling the context
// to avoid misreport error (it was possible if there are more than one stream between two compute nodes).
type notifyMessageResult struct {
	sender *messageSenderOnClient
	err    error
}

type notifyMessageSenderFactory func(
	ctx context.Context,
	sid string,
	toAddr string,
	mp *mpool.MPool,
	analyzeModule *AnalyzeModule,
) (*messageSenderOnClient, error)

// newRemoteCleanupContext bounds optional teardown by the original query.
func newRemoteCleanupContext(proc *process.Process) (context.Context, context.CancelFunc) {
	queryCtx := scopeRunQueryContext(proc)
	if queryCtx == nil && proc != nil {
		queryCtx = proc.Ctx
	}
	if queryCtx == nil {
		queryCtx = context.Background()
	}
	return context.WithTimeout(queryCtx, pipelineStreamFinishClientTimeout)
}

func (r *notifyMessageResult) clean(proc *process.Process, cleanupCtx context.Context) {
	if r.sender != nil {
		r.sender.close(cleanupCtx)
	}
	if r.err != nil {
		proc.Infof(proc.Ctx, "send notify message failed : %s", r.err)
	}
}

// sendNotifyMessage create n routines to notify the remote nodes where their receivers are.
// and keep receiving the data until the query was done or data is ended.
func (s *Scope) sendNotifyMessage(wg *sync.WaitGroup, resultChan chan notifyMessageResult) {
	s.sendNotifyMessageWithFactory(wg, resultChan, newMessageSenderOnClient)
}

func (s *Scope) sendNotifyMessageWithFactory(
	wg *sync.WaitGroup,
	resultChan chan notifyMessageResult,
	newSender notifyMessageSenderFactory,
) {
	// if context has done, it means the user or other part of the pipeline stops this query.
	closeWithError := func(err error, reg *process.WaitRegister, sender *messageSenderOnClient) {
		err, _ = process.NormalizePipelineRunError(err, s.Proc.Ctx, scopeRunQueryContext(s.Proc))
		// Publish durable terminal evidence before waking canceled consumers.
		sendRemoteNotifyCleanupTerminal(s.Proc, reg, err)
		err = finalizeRemoteResult(err, sender)
		s.cancelMergeSiblingsOnError(err)
		resultChan <- notifyMessageResult{err: err, sender: sender}
		wg.Done()
	}

	// start N goroutines to send notifications to remote nodes.
	// to notify the remote dispatch executor where its remote receivers are.
	// dispatch operator will use this stream connection to send data back.
	//
	// function `cnMessageHandle` at file `remoterunServer.go` will handle the notification.
	for i := range s.RemoteReceivRegInfos {
		wg.Add(1)

		op := &s.RemoteReceivRegInfos[i]
		fromAddr := op.FromAddr
		receiverIdx := op.Idx
		uuid := op.Uuid[:]

		errSubmit := ants.Submit(
			func() {
				sender, err := newSender(
					s.Proc.Ctx,
					s.Proc.GetService(),
					fromAddr,
					s.Proc.Mp(),
					nil,
				)
				if err != nil {
					closeWithError(err, s.Proc.Reg.MergeReceivers[receiverIdx], nil)
					return
				}
				message := cnclient.AcquireMessage()
				message.SetID(sender.streamSender.ID())
				message.SetMessageType(pbpipeline.Method_PrepareDoneNotifyMessage)
				sender.requestStreamProtocols(message)
				message.NeedNotReply = false
				message.Uuid = uuid

				sender.markReportingRequestStarted()
				if errSend := sender.streamSender.Send(sender.ctx, message); errSend != nil {
					closeWithError(errSend, s.Proc.Reg.MergeReceivers[receiverIdx], sender)
					return
				}
				sender.markStreamActive(pbpipeline.Method_PrepareDoneNotifyMessage)

				err = receiveMsgAndForward(sender, s.Proc.Reg.MergeReceivers[receiverIdx])
				closeWithError(err, s.Proc.Reg.MergeReceivers[receiverIdx], sender)
			},
		)

		if errSubmit != nil {
			closeWithError(errSubmit, s.Proc.Reg.MergeReceivers[receiverIdx], nil)
		}
	}
}

func sendRemoteNotifyCleanupTerminal(proc *process.Process, reg *process.WaitRegister, err error) bool {
	terminalSignal := process.BuildCleanupSignal(false, err)
	if _, ok := reg.PublishTerminal(terminalSignal); ok {
		return true
	}
	chLen, chCap := process.WaitRegisterChannelState(reg)
	process.WarnPipelineCleanupf(
		proc,
		"remote_notify_cleanup_send_terminal_signal",
		"remote notify cleanup could not publish terminal %s signal: channel_len=%d channel_cap=%d err=%v",
		terminalSignal.EventType.String(),
		chLen,
		chCap,
		err)
	return false
}

func receiveMsgAndForward(sender *messageSenderOnClient, forwardReg *process.WaitRegister) error {
	for {
		bat, end, err := sender.receiveBatch()
		if err != nil || end || bat == nil {
			return err
		}

		var receiverDone bool
		if receiverDone, err = forwardRemoteBatchWithContext(sender, forwardReg, bat, sender.mp); err != nil {
			return err
		}
		// A stopped receiver intentionally discarded the decoded batch, but the
		// remote sender still owns its credit until this ACK is sent.
		if err = sender.acknowledgeRemoteBatch(); err != nil {
			return err
		}
		if receiverDone {
			return nil
		}
	}
}

// defaultStarCountTombstoneThreshold: when estimated tombstone rows exceed this, skip StarCount
// and use per-block aggOptimize (only scan blocks with tombstones). Avoids CollectTombstoneStats
// Merge path taking seconds for large tombstone sets.
const defaultStarCountTombstoneThreshold = 5000000

// isSingleStarCountNoFilterNoGroupBy returns true if node has exactly one agg and it is starcount, with no filter and no groupby.
func isSingleStarCountNoFilterNoGroupBy(node *plan.Node) bool {
	if node == nil || len(node.AggList) != 1 || len(node.FilterList) != 0 || len(node.GroupBy) != 0 {
		return false
	}
	return plan2.IsBuiltinFunction(node.AggList[0].GetF(), function.STARCOUNT)
}

func (s *Scope) aggOptimize(c *Compile, rel engine.Relation, ctx context.Context) error {
	node := s.DataSource.node
	if node != nil && len(node.AggList) > 0 {
		// Partial results can replace input rows only when this scope also
		// owns the matching Group and MergeGroup over its TableScan.
		mergeGroup, scan := findScanMergeGroup(s.RootOp)
		// Fast path: single starcount without filter/groupby — only call rel.StarCount(), no scan.
		if isSingleStarCountNoFilterNoGroupBy(node) {
			if mergeGroup == nil {
				return nil
			}
			estimatedTombstoneRows, err := rel.EstimateCommittedTombstoneCount(ctx)
			if err != nil {
				return err
			}
			metricv2.StarcountEstimateTombstoneRowsHistogram.Observe(float64(estimatedTombstoneRows))

			threshold := defaultStarCountTombstoneThreshold
			var onSealedRows func(int64)
			if s.Proc != nil {
				if cfg, ok := runtime.GetStarCountTestConfig(s.Proc.GetService(), uint64(node.GetObjRef().GetObj())); ok {
					threshold = cfg.TombstoneThreshold
					onSealedRows = cfg.OnSealedRows
				}
			}
			if estimatedTombstoneRows > threshold {
				metricv2.StarcountPathPerBlockCounter.Inc()
				if len(node.RuntimeFilterProbeList) == 0 && node.Limit == nil && node.Offset == nil {
					var rows int64
					var remaining engine.RelData
					err := scan.MeasureReaderStartup(s.countSealedBlocksContext(c, ctx),
						func(ctx context.Context, analyzer process.Analyzer) error {
							var readErr error
							rows, remaining, readErr = disttae.CountSealedBlocks(ctx, rel, s.NodeInfo.Data, s.TxnOffset, analyzer)
							return readErr
						})
					if err != nil {
						return err
					}
					if remaining != nil {
						s.NodeInfo.Data = remaining
						mergeGroup.PartialResults = []any{rows}
						mergeGroup.PartialResultTypes = []types.T{types.T_int64}
						if onSealedRows != nil {
							onSealedRows(rows)
						}
						return nil
					}
				}
				// Fall through to the generic block aggregate optimization.
			} else {
				metricv2.StarcountPathFastCounter.Inc()
				fastStart := time.Now()
				totalRows, err := rel.StarCount(ctx)
				if err != nil {
					return err
				}
				metricv2.StarcountDurationHistogram.Observe(time.Since(fastStart).Seconds())
				metricv2.StarcountResultRowsHistogram.Observe(float64(totalRows))

				newRelData := s.NodeInfo.Data.BuildEmptyRelData(0)
				s.NodeInfo.Data = newRelData
				partialResults := []any{int64(totalRows)}
				partialResultTypes := []types.T{types.T_int64}
				mergeGroup.PartialResults = partialResults
				mergeGroup.PartialResultTypes = partialResultTypes
				s.StarCountOnly = true
				return nil
			}
		}

		partialResults, partialResultTypes, columnMap := checkAggOptimize(node)
		if partialResults != nil && mergeGroup != nil && s.NodeInfo.Data.DataCnt() > 1 {
			//append first empty block
			newRelData := s.NodeInfo.Data.BuildEmptyRelData(1)
			newRelData.AppendBlockInfo(&objectio.EmptyBlockInfo)
			//For each blockinfo in relData, if blk has no tombstones, then compute the agg result,
			//otherwise put it into newRelData.
			var (
				hasTombstone bool
				err2         error
			)

			fs, err := colexec.GetSharedFSFromProc(c.proc)
			if err != nil {
				return err
			}

			tombstones, err := collectTombstones(c, node, rel, engine.Policy_CollectAllTombstones)
			if err != nil {
				return err
			}
			readSpec := objectio.NewColumnReadSpecFromTableDef(node.TableDef)
			if err = engine.ForRangeBlockInfo(1, s.NodeInfo.Data.DataCnt(), s.NodeInfo.Data, func(blk *objectio.BlockInfo) (bool, error) {
				if hasTombstone, err2 = tombstones.HasBlockTombstone(
					ctx, &blk.BlockID, fs,
				); err2 != nil {
					return false, err2
				} else if blk.IsAppendable() || hasTombstone {
					newRelData.AppendBlockInfo(blk)
					return true, nil
				}
				if c.evalAggOptimize(node, blk, partialResults, partialResultTypes, columnMap, readSpec) != nil {
					partialResults = nil
					return false, nil
				}
				return true, nil
			}); err != nil {
				return err
			}

			if partialResults != nil {
				s.NodeInfo.Data = newRelData
				mergeGroup.PartialResults = partialResults
				mergeGroup.PartialResultTypes = partialResultTypes
			}
		}
	}
	return nil
}

// findScanMergeGroup finds the matching scan and aggregate owners in this scope.
func findScanMergeGroup(op vm.Operator) (*group.MergeGroup, *table_scan.TableScan) {
	for op != nil {
		base := op.GetOperatorBase()
		if base == nil || base.NumChildren() == 0 {
			break
		}
		child := base.GetChildren(0)
		if mergeGroup, ok := op.(*group.MergeGroup); ok {
			if groupOp, ok := child.(*group.Group); ok && groupOp.NumChildren() == 1 {
				if scan, ok := groupOp.GetChildren(0).(*table_scan.TableScan); ok {
					return mergeGroup, scan
				}
			}
		}
		op = child
	}
	return nil, nil
}

// Count using the snapshot already bound to the opened relation, under the
// scan's cancellation and with the relation's effective tenant and statement
// statistics (which may differ from the scan's inherited values).
func (s *Scope) countSealedBlocksContext(c *Compile, relationCtx context.Context) context.Context {
	ctx := s.readerContext(c)
	if ctx == nil {
		return relationCtx
	}
	if accountID, ok := relationCtx.Value(defines.TenantIDKey{}).(uint32); ok {
		ctx = defines.AttachAccountId(ctx, accountID)
	}
	if stats := statistic.StatsInfoFromContext(relationCtx); stats != nil {
		ctx = statistic.ContextWithStatsInfo(ctx, stats)
	}
	return ctx
}

func (s *Scope) readerContext(c *Compile) context.Context {
	// Reader construction belongs to the source scope's pipeline. Using the
	// compile/root context here leaves ParallelRun's child context unaware of a
	// StopSending cancellation until after BuildReaders returns, which races the
	// build-failure cleanup classification. The source context is derived from
	// the same query context and still carries the account/snapshot values that
	// callers add below.
	if s != nil && s.Proc != nil && s.Proc.Ctx != nil {
		return s.Proc.Ctx
	}
	if c != nil && c.proc != nil {
		return c.proc.Ctx
	}
	return nil
}

// isPartialScanScope reports whether this scope only owns a distributed CN
// subset of a larger scan, rather than the scan's complete block set.
func (s *Scope) isPartialScanScope() bool {
	return s != nil && (s.NodeInfo.CNCNT > 1 || (s.IsRemote && s.NodeInfo.CNCNT != 1))
}

func (s *Scope) readerBuildContext(c *Compile) context.Context {
	ctx := s.readerContext(c)
	if s.isPartialScanScope() {
		ctx = readutil.WithPartialScanScope(ctx)
	}
	return ctx
}

func (s *Scope) buildReaders(c *Compile) (readers []engine.Reader, cutoffDataSupported bool, err error) {
	if s.skipSelectiveInBackfill(c) {
		s.NodeInfo.Data = nil
		return emptyScanReaders(s.NodeInfo.Mcpu), false, nil
	}
	if s.DataSource != nil && s.DataSource.markGuard != nil {
		// The scan template can survive a retry while workers reset separately.
		if scan, ok := vm.GetLeafOp(s.RootOp).(*table_scan.TableScan); ok {
			scan.RuntimeFilterExprs = nil
		}
	}
	// StarCount-only path: aggOptimize already called rel.StarCount() and set PartialResults.
	// Return EmptyReaders so no data flows; MergeGroup will use PartialResults only.
	if s.StarCountOnly {
		return emptyScanReaders(s.NodeInfo.Mcpu), false, nil
	}

	// receive runtime filter and optimize the datasource.
	var runtimeFilterList []receivedRuntimeFilter
	var blockFilterList []*plan.Expr
	var emptyScan bool
	runtimeFilterList, emptyScan, err = s.waitForRuntimeFilters(c)
	defer releaseRuntimeKeyFilters(runtimeFilterList)
	if err != nil {
		return
	}
	if s.DataSource.node != nil && s.DataSource.node.NodeType == plan.Node_INDEX_SEARCH_SCAN {
		readers, err = s.buildVectorIndexReaders(runtimeFilterList, emptyScan)
		return
	}
	for i := range s.DataSource.FilterList {
		if plan2.IsFalseExpr(s.DataSource.FilterList[i]) {
			emptyScan = true
			break
		}
	}
	if emptyScan {
		// DROP and constant-false predicates prove that this scan has no rows.
		// Skipping only range collection still lets relation readers scan memory.
		s.NodeInfo.Data = nil // No reader owns the assigned ranges or tombstones.
		return emptyScanReaders(s.NodeInfo.Mcpu), false, nil
	}
	blockFilterList, err = s.handleRuntimeFilters(c, runtimeFilterList)
	if err != nil {
		return
	}
	// Keep inline candidate filters, but never prune the witness domain.
	if s.DataSource.witness != nil {
		blockFilterList = nil
	}
	err = s.getRelData(c, blockFilterList)
	if err != nil {
		return
	}
	s.addLocalDomainProbeRows()
	// Classify the actual ranges before readers take ownership and Data is
	// cleared. Unknown and composite implementations have no proven ordering
	// contract; calling their GetType can itself be unsupported.
	switch s.NodeInfo.Data.(type) {
	case *readutil.BlockListRelData, *readutil.ObjListRelData:
		cutoffDataSupported = true
	}

	switch {
	// A distributed remote scope only owns its assigned persisted blocks. Keep
	// using the engine reader, which deliberately excludes the memory-block
	// sentinel owned by the local scope. A single remote scope is different: it
	// owns the complete scan, including committed rows in this CN's partition
	// state, so it must use the relation reader below.
	case s.IsRemote && (s.NodeInfo.CNCNT != 1 || s.DataSource.Rel == nil):
		// this cannot use c.proc.Ctx directly, please refer to `default case`.
		ctx := s.readerBuildContext(c)
		if util.TableIsClusterTable(s.DataSource.TableDef.GetTableType()) {
			ctx = defines.AttachAccountId(ctx, catalog.System_Account)
		}
		if s.DataSource.AccountId != nil {
			ctx = defines.AttachAccountId(ctx, uint32(s.DataSource.AccountId.GetTenantId()))
		}
		hint := engine.FilterHint{}
		if tableDef := s.DataSource.TableDef; tableDef != nil {
			switch {
			case catalog.IsFullTextIndexTableType(tableDef.TableType, tableDef.Name):
				hint.MembershipFilterBytes = s.DataSource.MembershipFilterBytes
				if len(hint.MembershipFilterBytes) == 0 {
					hint.MembershipFilterBytes, _ = c.proc.Ctx.Value(
						defines.FulltextMembershipFilter{}).([]byte)
				}
			}
		}

		readers, err = c.e.BuildBlockReaders(
			ctx,
			c.proc,
			s.DataSource.Timestamp,
			s.DataSource.FilterExpr,
			s.DataSource.TableDef,
			s.NodeInfo.Data,
			s.NodeInfo.Mcpu,
			hint)
		if err != nil {
			return
		}
	// Reader can be generated from the relation on the executing CN.
	case s.DataSource.Rel != nil:
		ctx := s.readerBuildContext(c)
		if s.IsRemote {
			if util.TableIsClusterTable(s.DataSource.TableDef.GetTableType()) {
				ctx = defines.AttachAccountId(ctx, catalog.System_Account)
			}
			account := s.DataSource.AccountId
			if account == nil && s.DataSource.node != nil && s.DataSource.node.ObjRef != nil {
				account = s.DataSource.node.ObjRef.PubInfo
			}
			if account != nil {
				ctx = defines.AttachAccountId(ctx, uint32(account.GetTenantId()))
			}
		}
		stats := statistic.StatsInfoFromContext(ctx)
		crs := new(perfcounter.CounterSet)
		newCtx := perfcounter.AttachS3RequestKey(ctx, crs)

		hint := engine.FilterHint{AllowReplayFilter: s.DataSource.allowReplayFilter}
		// Pass runtime membership filter bytes to reader via FilterHint (for fulltext index table).
		if n := s.DataSource.node; n != nil && n.TableDef != nil &&
			catalog.IsFullTextIndexTableType(n.TableDef.TableType, n.TableDef.Name) {
			if s.IsRemote {
				hint.MembershipFilterBytes = s.DataSource.MembershipFilterBytes
			}
			if len(hint.MembershipFilterBytes) == 0 {
				if bf, ok := c.proc.Ctx.Value(defines.FulltextMembershipFilter{}).([]byte); ok {
					hint.MembershipFilterBytes = bf
				}
			}
		}

		readers, err = s.DataSource.Rel.BuildReaders(
			newCtx,
			c.proc,
			s.DataSource.FilterExpr,
			s.NodeInfo.Data,
			s.NodeInfo.Mcpu,
			s.TxnOffset,
			len(s.DataSource.OrderBy) > 0,
			engine.Policy_CheckAll,
			hint,
		)

		stats.AddScopePrepareS3Request(statistic.S3Request{
			List:      crs.FileService.S3.List.Load(),
			Head:      crs.FileService.S3.Head.Load(),
			Put:       crs.FileService.S3.Put.Load(),
			Get:       crs.FileService.S3.Get.Load(),
			Delete:    crs.FileService.S3.Delete.Load(),
			DeleteMul: crs.FileService.S3.DeleteMulti.Load(),
		})

		if err != nil {
			return
		}

	// Should get relation first to generate Reader.
	// FIXME:: s.NodeInfo.Rel == nil, partition table? -- this is an old comment, I just do a copy here.
	default:
		// This cannot modify the c.proc.Ctx here, but I don't know why.
		// Maybe there are some account related things stores in the context (using the context.WithValue),
		// and modify action will change the account.
		ctx := s.readerBuildContext(c)

		if util.TableIsClusterTable(s.DataSource.TableDef.GetTableType()) {
			ctx = defines.AttachAccountId(ctx, catalog.System_Account)
		}

		ctx, _ = scanSnapshotContext(ctx, c.proc.GetTxnOperator(), s.DataSource.node.ScanSnapshot)

		var mainRds []engine.Reader

		stats := statistic.StatsInfoFromContext(ctx)
		crs := new(perfcounter.CounterSet)
		newCtx := perfcounter.AttachS3RequestKey(ctx, crs)

		hint := engine.FilterHint{AllowReplayFilter: s.DataSource.allowReplayFilter}
		// Pass runtime membership filter bytes to reader via FilterHint (for fulltext index table).
		if n := s.DataSource.node; n != nil && n.TableDef != nil &&
			catalog.IsFullTextIndexTableType(n.TableDef.TableType, n.TableDef.Name) {
			if bfVal := c.proc.Ctx.Value(defines.FulltextMembershipFilter{}); bfVal != nil {
				if bf, ok := bfVal.([]byte); ok && len(bf) > 0 {
					hint.MembershipFilterBytes = bf
				}
			}
		}

		mainRds, err = s.DataSource.Rel.BuildReaders(
			newCtx,
			c.proc,
			s.DataSource.FilterExpr,
			s.NodeInfo.Data,
			s.NodeInfo.Mcpu,
			s.TxnOffset,
			len(s.DataSource.OrderBy) > 0,
			engine.Policy_CheckAll,
			hint,
		)
		if err != nil {
			return
		}
		readers = append(readers, mainRds...)

		stats.AddScopePrepareS3Request(statistic.S3Request{
			List:      crs.FileService.S3.List.Load(),
			Head:      crs.FileService.S3.Head.Load(),
			Put:       crs.FileService.S3.Put.Load(),
			Get:       crs.FileService.S3.Get.Load(),
			Delete:    crs.FileService.S3.Delete.Load(),
			DeleteMul: crs.FileService.S3.DeleteMulti.Load(),
		})

	}
	// just for quick GC.
	s.NodeInfo.Data = nil

	//for partition table.
	if len(readers) != s.NodeInfo.Mcpu {
		newReaders := make([]engine.Reader, 0, s.NodeInfo.Mcpu)
		step := len(readers) / s.NodeInfo.Mcpu
		for i := 0; i < len(readers); i += step {
			newReaders = append(newReaders, readutil.NewMergeReader(readers[i:i+step]))
		}
		readers = newReaders
	}
	if w := s.DataSource.witness; w != nil {
		c.closeWitnessReaders = table_scan.WrapWitnessReaders(readers, *w, s.Proc)
	}
	if !emptyScan && s.DataSource.markGuard != nil {
		s.applyMarkScanGuard(c)
	}
	return
}

// buildVectorIndexReaders builds the readers of an index search scan; dropped
// means a runtime filter proved the scan empty.
func (s *Scope) buildVectorIndexReaders(runtimeFilters []receivedRuntimeFilter, dropped bool) ([]engine.Reader, error) {
	node := s.DataSource.node
	spec := node.GetIndexSearchScan()
	if spec == nil || spec.GetIndex() == nil {
		return nil, moerr.NewInvalidInputNoCtx("vector index scan is missing index metadata")
	}
	p, ok := indexplugin.Get(spec.GetIndex().GetIndexAlgo())
	if !ok {
		return nil, moerr.NewNotSupportedNoCtxf("vector index algorithm %q is not registered", spec.GetIndex().GetIndexAlgo())
	}
	searcher, ok := p.(indexplugin.SearchPlugin)
	if !ok {
		return nil, moerr.NewNotSupportedNoCtxf("vector index algorithm %q has no scan reader", spec.GetIndex().GetIndexAlgo())
	}

	membership, membershipCount, hasMembership, membershipRequired := vectorScanMembershipFilter(runtimeFilters)
	currentSnapshot := timestamp.Timestamp{}
	if s.Proc != nil && s.Proc.GetTxnOperator() != nil {
		currentSnapshot = s.Proc.GetTxnOperator().Txn().SnapshotTS
	}
	identity, err := vectorscan.Identity(
		spec, currentSnapshot,
		s.TxnOffset, s.NodeInfo.CNCNT, s.NodeInfo.CNIDX)
	if err != nil {
		return nil, err
	}
	identity.IsRemote = s.IsRemote
	req, hasQuery, err := vectorscan.RequestFromScalar(
		spec, identity, membership, membershipCount, hasMembership, membershipRequired)
	if err != nil {
		return nil, err
	}
	if err := vectorscan.ApplySearchKnobs(&req, spec, s.Proc.GetResolveVariableFunc()); err != nil {
		return nil, err
	}
	req.MembershipFilterPassed = !hasMembership && hasMembershipFilterSpec(s.DataSource.RuntimeFilterSpecs)
	if dropped || !hasQuery {
		if hooks, ok := searcher.Search().(searchplugin.EmptyScanHooks); ok {
			if err := hooks.EmptyScan(s.Proc, spec, req); err != nil {
				return nil, err
			}
		}
		return emptyScanReaders(s.NodeInfo.Mcpu), nil
	}
	if factory, ok := searcher.Search().(searchplugin.ParallelHooks); ok && req.MembershipFilterRequired {
		readers, err := factory.NewReaders(s.Proc, spec, req, max(1, s.NodeInfo.Mcpu))
		if err != nil {
			return nil, err
		}
		if len(readers) != max(1, s.NodeInfo.Mcpu) {
			for _, reader := range readers {
				if reader != nil {
					_ = reader.Close()
				}
			}
			return nil, moerr.NewInvalidStateNoCtx("vector plugin returned an invalid reader count")
		}
		return searchplugin.RetainReaderKeys(readers, membership)
	}
	if s.NodeInfo.Mcpu > 1 {
		return nil, moerr.NewNotSupportedNoCtx("vector plugin has no local parallel-reader capability")
	}
	reader, err := searcher.Search().NewReader(s.Proc, spec, req)
	if err != nil {
		return nil, err
	}
	return searchplugin.RetainReaderKeys([]engine.Reader{reader}, membership)
}

// hasMembershipFilterSpec reports whether specs plan a membership runtime filter.
func hasMembershipFilterSpec(specs []*plan.RuntimeFilterSpec) bool {
	for _, spec := range specs {
		if spec != nil && spec.UseMembershipFilter {
			return true
		}
	}
	return false
}

func emptyScanReaders(count int) []engine.Reader {
	readers := make([]engine.Reader, max(1, count))
	for i := range readers {
		readers[i] = new(readutil.EmptyReader)
	}
	return readers
}

func vectorScanMembershipFilter(runtimeFilters []receivedRuntimeFilter) (docfilter.MembershipFilter, uint64, bool, bool) {
	for _, filter := range runtimeFilters {
		if filter.spec != nil && filter.spec.UseMembershipFilter {
			return filter.filter, filter.card, true, filter.spec.MustApply
		}
	}
	return nil, 0, false, false
}

func (s Scope) TypeName() string {
	return "compile.Scope"
}
