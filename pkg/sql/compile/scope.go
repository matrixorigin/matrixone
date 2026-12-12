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
	"encoding/hex"
	"errors"
	"net"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/cnservice/cnclient"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	commonutil "github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	pbpipeline "github.com/matrixorigin/matrixone/pkg/pb/pipeline"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/dispatch"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/filter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/group"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/output"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/table_function"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/table_scan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/window"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	metricv2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/util/trace"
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
		op.Free(s.Proc, false, nil)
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

func refreshGroupConcatMaxLen(scopes []*Scope, proc *process.Process) error {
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
			var aggs []aggexec.AggFuncExecExpression
			switch arg := op.(type) {
			case *group.Group:
				aggs = arg.Aggs
			case *group.MergeGroup:
				aggs = arg.Aggs
			case *window.Window:
				aggs = arg.Aggs
			}

			for i := range aggs {
				if aggs[i].GetAggID() != aggexec.AggIdOfGroupConcat {
					continue
				}
				if !resolved {
					value, err := resolveVariableOrDefault(proc, "group_concat_max_len", true, false)
					if err != nil {
						return err
					}
					sessionMaxLen, ok := value.(int64)
					if !ok || sessionMaxLen < 0 {
						return moerr.NewInternalErrorNoCtxf(
							"group_concat_max_len has invalid value %v", value)
					}
					maxLen = uint64(sessionMaxLen)
					resolved = true
				}
				aggs[i].SetExtraConfig(aggexec.RefreshGroupConcatConfigMaxLen(
					aggs[i].GetExtraConfig(), maxLen))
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

func (s *Scope) resetForReuse(c *Compile) (err error) {
	s.resourceExecutedLocally = false

	if err = vm.HandleAllOp(s.RootOp, func(parentOp vm.Operator, op vm.Operator) error {
		if op.OpType() == vm.Output {
			op.(*output.Output).Func = c.resultWriter()
		}
		return nil
	}); err != nil {
		return err
	}

	if s.DataSource != nil && !s.DataSource.isConst {
		s.DataSource.R = nil
	}

	// The previous execution's cleanup delivered terminal signals into this
	// scope's pipeline edges and marked them done (doneClosed/endRecorded).
	// A done edge silently rejects both data and End signals, so a reused
	// pipeline would leave its receivers waiting forever. Clear the terminal
	// state so the edges can carry the next execution's signals.
	// See: https://github.com/matrixorigin/matrixone/issues/25614
	if s.Proc != nil {
		for _, reg := range s.Proc.Reg.MergeReceivers {
			reg.ResetTerminalStateForReuse()
		}
	}

	if s.ScopeAnalyzer != nil {
		s.ScopeAnalyzer.Reset()
	}

	// Reset StarCount cache so next run re-executes StarCount with new snapshot.
	s.StarCountOnly = false
	if s.StarCountMergeGroup != nil {
		s.StarCountMergeGroup.PartialResults = nil
	}

	return nil
}

func (s *Scope) initDataSource(c *Compile) (err error) {
	if s.DataSource == nil || s.DataSource.isConst {
		return nil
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
	phase := "run_pipeline"
	defer func() {
		if e := recover(); e != nil {
			err = moerr.ConvertPanicError(s.Proc.Ctx, e)
			c.proc.Error(c.proc.Ctx, "panic in scope run",
				zap.String("sql", commonutil.Abbreviate(c.sql, 500)),
				zap.String("error", err.Error()))
		}
		if p != nil {
			// Cleanup cancels the pipeline even when the failure came from a
			// dependency. Classify the result while its context still reflects
			// what happened during execution.
			err = s.finishRunError(phase, err)
			err = cleanupScopePipeline(p, s.Proc, c.isPrepare, err)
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
		_, err = p.Run(s.Proc)
	} else {
		id := uint64(0)
		if s.DataSource.TableDef != nil {
			id = s.DataSource.TableDef.TblId
		}
		p = pipeline.New(id, s.DataSource.Attributes, s.RootOp)
		if s.DataSource.isConst {
			s.ScopeAnalyzer.Stop()
			_, err = p.Run(s.Proc)
		} else {
			if s.DataSource.R == nil {
				s.NodeInfo.Data = readutil.BuildEmptyRelData()
				stats := statistic.StatsInfoFromContext(c.proc.GetTopContext())

				buildStart := time.Now()
				readers, err := s.buildReaders(c)
				stats.AddBuildReaderTimeConsumption(time.Since(buildStart))
				if err != nil {
					phase = "build_serial_reader"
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
			// For a SELECT, Compile sets needLockMeta only for a pessimistic
			// plan with LOCK_OP. Refresh on every run, including prepared reuse.
			if ts, ok := vm.GetLeafOp(s.RootOp).(*table_scan.TableScan); ok {
				q := c.pn.GetQuery()
				ts.PreferSmallExtentReads = c.IsTpQuery() && c.needLockMeta && q != nil && q.StmtType == plan.Query_SELECT
			}
			s.ScopeAnalyzer.Stop()
			_, err = p.RunWithReader(s.DataSource.R, tag, s.Proc)
		}
	}
	return err
}

var scopeCancellationFailure = logutil.Event{
	Name:    "pipeline.scope.cancellation_failure",
	Message: "scope returned a cancellation-related error",
}

func (s *Scope) finishRunError(phase string, rawErr error) error {
	if rawErr == nil {
		return nil
	}
	proc := s.Proc
	queryCtx := scopeRunQueryContext(proc)
	err, normalized := normalizeScopeRunError(rawErr, proc.Ctx, queryCtx)
	if err != nil && isScopeCancellationError(rawErr) {
		// Observe the contexts before Cleanup cancels the pipeline. Context
		// state at this boundary does not identify the first cancellation.
		scopeCancellationFailure.WarnLazy(func() []zap.Field {
			pipelineErr, pipelineCause := scopeCancellationContextState(proc.Ctx)
			var activeQueryCtx context.Context
			if proc.Base != nil {
				activeQueryCtx, _ = process.GetQueryCtxFromProc(proc)
			}
			queryErr, queryCause := scopeCancellationContextState(activeQueryCtx)
			fields := []zap.Field{
				zap.String("phase", phase),
				zap.Bool("normalized", normalized),
				zap.NamedError("raw_error", rawErr),
				zap.Error(err),
				zap.NamedError("pipeline_error", pipelineErr),
				zap.NamedError("pipeline_cause", pipelineCause),
				zap.Bool("query_context_available", activeQueryCtx != nil),
				zap.NamedError("query_error", queryErr),
				zap.NamedError("query_cause", queryCause),
			}
			if s.NodeInfo.Addr != "" {
				fields = append(fields, zap.String("node_addr", s.NodeInfo.Addr))
			}
			span := trace.SpanFromContext(proc.Ctx).SpanContext()
			if proc.Base != nil {
				topCtx := proc.GetTopContext()
				topErr, topCause := scopeCancellationContextState(topCtx)
				fields = append(fields, zap.NamedError("top_error", topErr), zap.NamedError("top_cause", topCause))
				if span.IsEmpty() {
					span = trace.SpanFromContext(topCtx).SpanContext()
				}
				if service := proc.GetService(); service != "" {
					fields = append(fields, zap.String("service", service))
				}
				if queryID := proc.QueryId(); queryID != "" {
					fields = append(fields, zap.String("query_id", queryID))
				}
				profile := proc.GetStmtProfile()
				if id := profile.GetStmtId(); id != uuid.Nil {
					fields = append(fields, logutil.StatementIdField(id.String()))
				}
				if id := profile.GetTxnId(); id != uuid.Nil {
					fields = append(fields, logutil.TxnIdField(hex.EncodeToString(id[:])))
				} else if txn := proc.GetTxnOperator(); txn != nil {
					if id := txn.Txn().ID; len(id) != 0 {
						fields = append(fields, logutil.TxnIdField(hex.EncodeToString(id)))
					}
				}
			}
			if !span.IsEmpty() {
				fields = append(fields, trace.SpanField(span))
			}
			op := s.RootOp.GetOperatorBase()
			fields = append(fields,
				zap.Stringer("root_operator", s.RootOp.OpType()),
				zap.Int32("operator_id", op.GetOperatorID()),
				zap.Int32("parallel_id", op.GetParalleID()),
			)
			return fields
		})
	}
	return err
}

func (s *Scope) FreeOperator(c *Compile) {
	for _, scope := range s.PreScopes {
		scope.FreeOperator(c)
	}

	vm.HandleAllOp(s.RootOp, func(aprentOp vm.Operator, op vm.Operator) error {
		op.Free(c.proc, false, nil)
		return nil
	})
}

func (s *Scope) InitAllDataSource(c *Compile) error {
	if s.VectorQueryScope {
		return nil // provider/候选 reader 在实际选择并启动时才初始化。
	}
	err := s.initDataSource(c)
	if err != nil {
		return err
	}
	for _, scope := range s.PreScopes {
		err := scope.InitAllDataSource(c)
		if err != nil {
			return err
		}
	}
	return nil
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
func (s *Scope) MergeRun(c *Compile) (err error) {
	if s.localInsertObjects != nil {
		if err = s.localInsertObjects.Begin(s.Proc.Ctx); err != nil {
			return err
		}
		// The pre-scope join below runs before retiring the object owner.
		defer func() {
			if n := s.localInsertObjects.Finish(); n != 0 && err == nil {
				err = moerr.NewInternalErrorf(s.Proc.Ctx, "%d local INSERT objects were not adopted by the workspace", n)
			}
		}()
	}
	if s.ScopeAnalyzer == nil {
		s.ScopeAnalyzer = NewScopeAnalyzer()
	}
	s.ScopeAnalyzer.Start()
	defer s.ScopeAnalyzer.Stop()

	if s.VectorQueryScope {
		return s.runVectorQueryScope(c)
	}

	// specific case.
	if c.IsTpQuery() && !c.hasMergeOp {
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
	var notifyMessageResultReceiveChan chan notifyMessageResult
	defer func() {
		if p := recover(); p != nil {
			if s.localInsertObjects != nil {
				s.cancelMergeSiblingsOnError(moerr.ConvertPanicError(s.Proc.Ctx, p))
				wg.Wait()
			}
			panic(p)
		}
		wg.Wait()
		err = collectMergeRunResults(
			s.Proc,
			scopeRunResult{err: err, classified: true},
			preScopeResultReceiveChan,
			notifyMessageResultReceiveChan)
	}()

	// step 1.
	for i := range s.PreScopes {
		wg.Add(1)

		scope := s.PreScopes[i]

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
					cleanPipelineWitchStartFail(scope, err, c.isPrepare)
				}
				s.cancelMergeSiblingsOnError(err)
				preScopeResultReceiveChan <- newScopeRunResult(err, scope)
			})

		// build routine failed.
		if submitPreScope != nil {
			wg.Done() // this is necessary, because the submitPreScope may panic.
			cleanPipelineWitchStartFail(scope, submitPreScope, c.isPrepare)
			s.cancelMergeSiblingsOnError(submitPreScope)
			preScopeResultReceiveChan <- newScopeRunResult(submitPreScope, scope)
		}
	}

	// step 2.
	if len(s.RemoteReceivRegInfos) > 0 {
		notifyMessageResultReceiveChan = make(chan notifyMessageResult, len(s.RemoteReceivRegInfos))
		s.sendNotifyMessage(&wg, notifyMessageResultReceiveChan)
	}

	// step 3.
	preScopeCount := len(s.PreScopes)
	remoteScopeCount := len(s.RemoteReceivRegInfos)
	//after parallelRun, prescope count may change. we need to save this before parallelRun

	err = s.ParallelRun(c)
	if err != nil {
		return s.cancelMergeSiblingsOnError(err)
	}

	// receive and check error from pre-scopes and remote scopes.
	if remoteScopeCount == 0 {
		for i := 0; i < preScopeCount; i++ {
			result := <-preScopeResultReceiveChan
			result, _ = result.resolveCancelCause()
			if err = result.err; err != nil {
				return err
			}
		}
		return nil
	}

	for {
		select {
		case result := <-preScopeResultReceiveChan:
			result, _ = result.resolveCancelCause()
			err := result.err
			if err != nil {
				return s.cancelMergeSiblingsOnError(err)
			}
			preScopeCount--

		case result := <-notifyMessageResultReceiveChan:
			result.clean(s.Proc)
			if result.err != nil {
				return s.cancelMergeSiblingsOnError(result.err)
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
func collectMergeRunResults(
	proc *process.Process,
	current scopeRunResult,
	preScopeResults <-chan scopeRunResult,
	notifyResults <-chan notifyMessageResult,
) error {
	for len(preScopeResults) > 0 {
		current = preferPrimaryScopeResult(current, <-preScopeResults)
	}
	for len(notifyResults) > 0 {
		result := <-notifyResults
		current = preferPrimaryScopeResult(current, scopeRunResult{err: result.err, classified: true})
		result.clean(proc)
	}
	current, _ = current.resolveCancelCause()
	return current.err
}

// cancelMergeSiblingsOnError breaks the wait-for cycle between a failed
// pipeline, its sibling goroutines, and remote receiver registration. It must
// run before MergeRun waits for those siblings to exit. The execution owner
// classifies the error before cleanup, so a benign local stop arrives as nil.
func (s *Scope) cancelMergeSiblingsOnError(err error) error {
	if err != nil && s != nil && s.Proc != nil {
		table_function.CloseCurrentRolesExecutionCache(s.Proc.Ctx, err)
		if s.Proc.Cancel != nil {
			s.Proc.Cancel(err)
		}
	}
	return err
}

// cleanPipelineWitchStartFail is used to clean up the pipelines that has failed to start due to a certain reasons.
func cleanPipelineWitchStartFail(sp *Scope, fail error, isPrepare bool) {
	p := pipeline.New(0, nil, sp.RootOp)
	_ = cleanupScopePipeline(p, sp.Proc, isPrepare, fail)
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

	runErr := err
	runErr = suppressRemoteRunCancelError(
		s.Proc.Ctx,
		scopeRunQueryContext(s.Proc),
		runErr,
	)
	if runErr != nil && s.Proc.Cancel != nil {
		s.Proc.Cancel(runErr)
	}
	// this clean-up action shouldn't be called before context check.
	// because the clean-up action will cancel the context, and error will be suppressed.
	p.CleanRootOperator(s.Proc, runErr != nil, c.isPrepare, runErr)

	// sender should be closed after cleanup (tell the children-pipeline that query was done).
	if sender != nil {
		if runErr == nil {
			sender.prepareForLocalCleanup()
		}
		sender.close()
	}
	return runErr
}

func (s *Scope) failRemoteRunBeforeStart(c *Compile, err error) error {
	if c != nil && c.proc != nil && c.proc.Cancel != nil {
		c.proc.Cancel(err)
	}
	cleanPipelineWitchStartFail(s, err, c.isPrepare)
	return err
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
	logCleanup := process.WarnPipelineCleanupf
	if normalized && normalizedErr == nil {
		logCleanup = process.DebugPipelineCleanupf
	}
	logCleanup(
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
			err = moerr.ConvertPanicError(s.Proc.Ctx, e)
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
			err, normalized = normalizeScopeRunError(
				err,
				s.Proc.Ctx,
				queryCtx,
			)
			if isScopeCancellationError(rawErr) {
				reportParallelScopeBuildCancellation(s, rawErr, err, normalized, queryCtx)
			}
			err = cleanupScopePipeline(pipeline.NewMerge(s.RootOp), s.Proc, c.isPrepare, err)
			if edge := s.remoteWriteBackEdge; err == nil && edge != nil {
				// The template Connector retired one sender. Reader construction
				// was stopped before any copies could run, but the write-back
				// Merge was already started with the full parallel sender count.
				for i := 1; i < edge.NilBatchCnt; i++ {
					edge.SendEnd()
				}
			}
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
	setContextForParallelScope(parallelScope, s.Proc.Ctx, s.Proc.Cancel)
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
	if err := c.attachRuntimeAllocationOwners(ss); err != nil {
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
	readers, err := s.buildReaders(c)
	if err != nil {
		return nil, err
	}
	// only one scan reader, it can just run without any merge.
	if s.NodeInfo.Mcpu == 1 {
		s.DataSource.R = readers[0]
		s.DataSource.R.SetOrderBy(s.DataSource.OrderBy)
		s.DataSource.R.SetIndexParam(s.DataSource.readerIndexParam())
		return s, nil
	}

	ms, ss := newParallelScope(s)
	for i := range ss {
		recvMsgList := slices.Clone(s.DataSource.RecvMsgList)
		for j := range recvMsgList {
			if recvMsgList[j].MsgType == int32(message.MsgTopValue) {
				recvMsgList[j].MsgTag += int32(i) << 16
			}
		}

		readers[i].SetOrderBy(s.DataSource.OrderBy)
		readers[i].SetIndexParam(s.DataSource.readerIndexParam())

		ss[i].DataSource = &Source{
			R:            readers[i],
			SchemaName:   s.DataSource.SchemaName,
			RelationName: s.DataSource.RelationName,
			Attributes:   s.DataSource.Attributes,
			AccountId:    s.DataSource.AccountId,
			node:         s.DataSource.node,
			RecvMsgList:  recvMsgList,
		}
	}
	if err := c.attachRuntimeAllocationOwners(ss); err != nil {
		s.discardParallelGeneration(ms)
		return nil, err
	}

	return ms, nil
}

func (s *Scope) getRelData(c *Compile, blockExprList []*plan.Expr) error {
	var rel engine.Relation
	var db engine.Database
	var ctx context.Context
	var err error
	checked := checkedPublishedScan(s.DataSource.node)
	if checked {
		rel, db, ctx, err = s.checkedPublishedRangesSource(c)
	} else {
		rel, db, ctx, err = c.handleDbRelContext(s.DataSource.node, s.IsRemote)
	}
	if err != nil {
		return err
	}

	if s.NodeInfo.CNCNT == 1 {
		rsp := &engine.RangesShuffleParam{
			Node:  s.DataSource.node,
			CNCNT: s.NodeInfo.CNCNT,
			CNIDX: s.NodeInfo.CNIDX,
			Init:  false,
		}
		ranges, err := c.expandRanges(
			s.DataSource.node,
			rel,
			db,
			ctx,
			blockExprList,
			engine.Policy_CollectAllData,
			rsp)
		if err != nil {
			return err
		}
		_, combined := ranges.(*disttae.CombinedRelData)
		canOptimizeAgg := !combined
		if checked && !combined && s.IsRemote && s.NodeInfo.Data != nil {
			// The worker's snapshot does not carry the coordinator's workspace
			// deletes. Keep the shipped tombstones even when this worker owns
			// the complete scan and builds a reader from the local handle.
			if tombstones := s.NodeInfo.Data.GetTombstones(); tombstones != nil &&
				(tombstones.HasAnyInMemoryTombstone() || tombstones.HasAnyTombstoneFile()) {
				if err := ranges.AttachTombstones(tombstones); err != nil {
					return err
				}
				// The aggregate shortcuts inspect the worker relation, not
				// the coordinator's deletes attached to the reader input.
				canOptimizeAgg = false
			}
		}
		s.NodeInfo.Data = ranges
		if canOptimizeAgg {
			if err := s.aggOptimize(c, rel, ctx); err != nil {
				return err
			}
		}
		// Relation handles are not serialized. The executing CN opened this
		// relation and owns the entire singleton scan, including the memory
		// sentinel from Policy_CollectAllData.
		if s.IsRemote {
			if checked {
				s.DataSource.Rel = rel
			} else {
				s.DataSource.Rel = engine.NewRelationHandle(rel)
			}
		}
		return nil
	}

	rsp := s.rangesShuffleParam()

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
		)
		return err
	}

	// remote
	committed, err := c.expandRanges(
		s.DataSource.node,
		rel,
		db,
		ctx,
		blockExprList,
		policyForRemote,
		rsp,
	)

	if err != nil {
		return err
	}
	// Do not publish ranges to the block reader until the coordinator's
	// tombstones have been attached successfully.
	if err := committed.AttachTombstones(s.NodeInfo.Data.GetTombstones()); err != nil {
		return err
	}
	s.NodeInfo.Data = committed
	return nil
}

func (s *Scope) rangesShuffleParam() *engine.RangesShuffleParam {
	node := s.DataSource.node
	ivf := plan2.IsIvfSearchEntriesInternalScan(node)
	return &engine.RangesShuffleParam{
		Node:              node,
		CNCNT:             s.NodeInfo.CNCNT,
		CNIDX:             s.NodeInfo.CNIDX,
		ShuffleByObjectID: ivf,
		// The entries query runs locally inside each outer table-function
		// worker. Physical locality alone does not identify the memtable owner.
		IsLocalCN: !s.IsRemote && (!ivf || s.NodeInfo.CNIDX == 0),
	}
}

func localRangesPolicy(node *plan.Node, cnidx int32) engine.DataCollectPolicy {
	if plan2.IsIvfSearchEntriesInternalScan(node) && cnidx > 0 {
		return engine.Policy_CollectCommittedPersistedData
	}
	return engine.Policy_CollectAllData
}

type receivedRuntimeFilter struct {
	spec *plan.RuntimeFilterSpec
	expr *plan.Expr
}

func (s *Scope) waitForRuntimeFilters(c *Compile) ([]receivedRuntimeFilter, bool, error) {
	var runtimeFilters []receivedRuntimeFilter

	if len(s.DataSource.RuntimeFilterSpecs) > 0 {
		for _, spec := range s.DataSource.RuntimeFilterSpecs {
			msgReceiver := message.NewMessageReceiver([]int32{spec.Tag}, message.AddrBroadCastOnCurrentCN(), c.proc.GetMessageBoard())
			msgs, ctxDone, err := msgReceiver.ReceiveMessage(true, s.Proc.Ctx)
			if err != nil {
				return nil, false, err
			}
			if ctxDone {
				return nil, false, nil
			}
			for i := range msgs {
				msg, ok := msgs[i].(message.RuntimeFilterMessage)
				if !ok {
					panic("expect runtime filter message, receive unknown message!")
				}
				switch msg.Typ {
				case message.RuntimeFilter_PASS:
					continue
				case message.RuntimeFilter_DROP:
					return nil, true, nil
				case message.RuntimeFilter_IN:
					inExpr := plan2.MakeInExpr(c.proc.Ctx, spec.Expr, msg.Card, msg.Data, spec.MatchPrefix)
					runtimeFilters = append(runtimeFilters, receivedRuntimeFilter{spec: spec, expr: inExpr})

					// TODO: implement BETWEEN expression
				}
			}
		}
	}

	return runtimeFilters, false, nil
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
			if err := c.replaceFoldExpr(s.Proc, e); err != nil {
				return nil, err
			}
		}
		err := c.evalFoldExpr(s.Proc, e)
		if err != nil {
			return nil, err
		}
	}

	if len(runtimeInExprList) == 0 && len(blockFilterList) == 0 {
		return nil, nil
	}
	return append(runtimeInExprList, blockFilterList...), nil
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

	// fake scope is used to merge parallel scopes, and do nothing itself
	rs := newScope(Normal)
	rs.Proc = s.Proc.NewContextChildProc(0)

	parallelScopes := make([]*Scope, s.NodeInfo.Mcpu)
	dupCtx := newOperatorDupContext()
	for i := 0; i < s.NodeInfo.Mcpu; i++ {
		parallelScopes[i] = newScope(Normal)
		parallelScopes[i].NodeInfo = s.NodeInfo
		parallelScopes[i].NodeInfo.Mcpu = 1
		parallelScopes[i].Proc = rs.Proc.NewContextChildProc(0)
		parallelScopes[i].TxnOffset = s.TxnOffset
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

const (
	notifyMessageRetryInitialInterval = 100 * time.Millisecond
	notifyMessageRetryMaxInterval     = time.Second
)

type notifyMessageSenderFactory func(
	ctx context.Context,
	sid string,
	toAddr string,
	mp *mpool.MPool,
	analyzeModule *AnalyzeModule,
) (*messageSenderOnClient, error)

var errRemoteNotifyRegistrationTimeout = moerr.NewInternalErrorNoCtx("remote receiver registration did not finish after its pipeline stopped")

// A dispatch needs to learn about every receiver even if its local pipeline
// finishes before registration. Query cancellation still interrupts setup;
// after a local stop, bound the time spent completing that registration.
func remoteNotifyRegistrationContext(queryCtx, scopeCtx context.Context, afterStop time.Duration) (context.Context, func()) {
	ctx, cancel := context.WithCancelCause(queryCtx)
	stop := context.AfterFunc(scopeCtx, func() {
		timer := time.NewTimer(afterStop)
		defer timer.Stop()
		select {
		case <-timer.C:
			cancel(errRemoteNotifyRegistrationTimeout)
		case <-ctx.Done():
		}
	})
	return ctx, func() {
		stop()
		cancel(nil)
	}
}

func remoteNotifyRegistrationError(ctx, scopeCtx context.Context, err error) error {
	if errors.Is(context.Cause(ctx), errRemoteNotifyRegistrationTimeout) {
		return errRemoteNotifyRegistrationTimeout
	}
	if ctx.Err() == nil && scopeCtx.Err() != nil && isScopeCancellationError(err) {
		if cause := context.Cause(scopeCtx); cause != nil && !isScopeCancellationError(cause) {
			return cause
		}
		// The registration uses the still-live query context. A cancellation
		// from elsewhere cannot be normalized as a successful local stop: the
		// remote producer may otherwise wait forever for this receiver.
		return moerr.NewInternalErrorNoCtxf("remote receiver registration failed: %v", err)
	}
	return err
}

// clean do final work for a notifyMessageResult.
func (r *notifyMessageResult) clean(proc *process.Process) {
	if r.sender != nil {
		if r.err == nil {
			r.sender.prepareForLocalCleanup()
		}
		r.sender.close()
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
	s.sendNotifyMessageWithFactoryAndWait(
		wg,
		resultChan,
		newSender,
		waitRemoteDispatchRetry,
	)
}

type notifyMessageRetryWait func(context.Context, int, uuid.UUID) error

func waitRemoteDispatchRetry(
	ctx context.Context,
	attempt int,
	uid uuid.UUID,
) error {
	delay := notifyMessageRetryDelay(attempt, uid)
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return remoteRegistrationContextError(ctx)
	case <-timer.C:
		return nil
	}
}

func notifyMessageRetryDelay(attempt int, uid uuid.UUID) time.Duration {
	if attempt < 0 {
		attempt = 0
	}
	delay := notifyMessageRetryInitialInterval
	for i := 0; i < attempt && delay < notifyMessageRetryMaxInterval; i++ {
		delay *= 2
	}
	if delay > notifyMessageRetryMaxInterval {
		delay = notifyMessageRetryMaxInterval
	}

	// Stable per-receiver jitter avoids synchronizing thousands of legacy-peer
	// compatibility retries while keeping tests and behavior deterministic.
	seed := uint32(uid[12])<<24 |
		uint32(uid[13])<<16 |
		uint32(uid[14])<<8 |
		uint32(uid[15])
	seed ^= uint32(attempt+1) * 0x9e3779b9
	jitterPercent := int(seed%41) - 20 // [-20%, +20%]
	return delay + time.Duration(int64(delay)*int64(jitterPercent)/100)
}

func (s *Scope) sendNotifyMessageWithFactoryAndWait(
	wg *sync.WaitGroup,
	resultChan chan notifyMessageResult,
	newSender notifyMessageSenderFactory,
	waitRetry notifyMessageRetryWait,
) {
	// if context has done, it means the user or other part of the pipeline stops this query.
	closeWithError := func(err error, reg *process.WaitRegister, sender *messageSenderOnClient) {
		err, _ = normalizeScopeRunError(
			err,
			s.Proc.Ctx,
			scopeRunQueryContext(s.Proc),
		)
		s.cancelMergeSiblingsOnError(err)
		sendRemoteNotifyCleanupTerminal(s.Proc, reg, err)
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
				attempt := 0
				for {
					queryCtx := scopeRunQueryContext(s.Proc)
					if queryCtx == nil {
						queryCtx = s.Proc.Ctx
					}
					registrationCtx, finishRegistration := remoteNotifyRegistrationContext(queryCtx, s.Proc.Ctx, pipelineStreamFinishClientTimeout)
					sender, err := newSender(
						registrationCtx,
						s.Proc.GetService(),
						fromAddr,
						s.Proc.Mp(),
						nil,
					)
					if err != nil {
						err = remoteNotifyRegistrationError(registrationCtx, s.Proc.Ctx, err)
						finishRegistration()
						closeWithError(err, s.Proc.Reg.MergeReceivers[receiverIdx], nil)
						return
					}
					message := cnclient.AcquireMessage()
					message.SetID(sender.streamSender.ID())
					message.SetMessageType(pbpipeline.Method_PrepareDoneNotifyMessage)
					sender.requestStreamProtocols(message)
					message.NeedNotReply = false
					message.Uuid = uuid

					if errSend := sender.streamSender.Send(sender.ctx, message); errSend != nil {
						errSend = remoteNotifyRegistrationError(registrationCtx, s.Proc.Ctx, errSend)
						finishRegistration()
						closeWithError(errSend, s.Proc.Reg.MergeReceivers[receiverIdx], sender)
						return
					}
					sender.markStreamActive(pbpipeline.Method_PrepareDoneNotifyMessage)
					sender.useScopeContext(s.Proc.Ctx)
					finishRegistration()

					err = receiveMsgAndForward(sender, s.Proc.Reg.MergeReceivers[receiverIdx])
					if !isRemoteDispatchNotRegisteredYetError(err) {
						closeWithError(err, s.Proc.Reg.MergeReceivers[receiverIdx], sender)
						return
					}
					// "not registered yet" is an expected retry response. The
					// negotiated terminal response proves the old attempt can use
					// FIN/ACK after its server cleanup barrier.
					sender.prepareForLocalCleanup()
					sender.close()
					metricv2.PipelineRemoteNotifyRetryCounter.Inc()
					if err = waitRetry(s.Proc.Ctx, attempt, op.Uuid); err != nil {
						closeWithError(err, s.Proc.Reg.MergeReceivers[receiverIdx], nil)
						return
					}
					attempt++
				}
			},
		)

		if errSubmit != nil {
			closeWithError(errSubmit, s.Proc.Reg.MergeReceivers[receiverIdx], nil)
		}
	}
}

func sendRemoteNotifyCleanupTerminal(proc *process.Process, reg *process.WaitRegister, err error) bool {
	terminalSignal := process.BuildCleanupSignal(false, err)
	signalCtx, signalCancel := context.WithTimeout(context.TODO(), process.PipelineSignalSendTimeout)
	defer signalCancel()

	if process.SendPipelineSignalWithContext(signalCtx, reg, terminalSignal) {
		return true
	}
	process.LogPipelineTerminalNotEnqueued(proc, "remote_notify_cleanup_send_terminal_signal", reg, terminalSignal)

	if terminalSignal.EventType != process.EventEnd {
		return false
	}

	fallbackErr := process.ErrPipelineEndSignalDeliveryFailed
	fallbackSignal := process.NewAbortSignal(fallbackErr)
	if process.SendPipelineSignalWithContext(signalCtx, reg, fallbackSignal) {
		return false
	}
	process.LogPipelineTerminalNotEnqueued(proc, "remote_notify_cleanup_send_fallback_abort_signal", reg, fallbackSignal)
	return false
}

func scopeRunQueryContext(proc *process.Process) context.Context {
	if proc == nil || proc.Base == nil {
		return nil
	}
	queryCtx, _ := process.GetQueryCtxFromProc(proc)
	if queryCtx != nil {
		return queryCtx
	}
	return proc.GetTopContext()
}

func isScopeCancellationError(err error) bool {
	if err == nil {
		return false
	}
	// A joined result is cancellation fallout only when every leaf is
	// cancellation-shaped. One cancellation sibling must not hide a
	// substantive execution failure.
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		children := joined.Unwrap()
		if len(children) == 0 {
			return false
		}
		for _, child := range children {
			if !isScopeCancellationError(child) {
				return false
			}
		}
		return true
	}
	if wrapped, ok := err.(interface{ Unwrap() error }); ok {
		if child := wrapped.Unwrap(); child != nil {
			return isScopeCancellationError(child)
		}
	}
	return errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) ||
		moerr.IsMoErrCode(err, moerr.ErrQueryInterrupted)
}

func isScopeCancellationFrom(err error, contextErr error) bool {
	if err == nil || contextErr == nil {
		return false
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		children := joined.Unwrap()
		if len(children) == 0 {
			return false
		}
		for _, child := range children {
			if !isScopeCancellationFrom(child, contextErr) {
				return false
			}
		}
		return true
	}
	if wrapped, ok := err.(interface{ Unwrap() error }); ok {
		if child := wrapped.Unwrap(); child != nil {
			return isScopeCancellationFrom(child, contextErr)
		}
	}
	return errors.Is(err, contextErr) ||
		moerr.IsMoErrCode(err, moerr.ErrQueryInterrupted)
}

// normalizeScopeRunError distinguishes a substantive execution failure from
// cancellation fallout. An internally canceled pipeline may finish
// successfully, while query cancellation and substantive cancel causes remain
// terminal and must poison the remote stream.
func normalizeScopeRunError(
	err error,
	pipelineCtx context.Context,
	queryCtx context.Context,
) (error, bool) {
	if err == nil || !isScopeCancellationError(err) ||
		pipelineCtx == nil || pipelineCtx.Err() == nil {
		return err, false
	}
	if queryCtx != nil {
		if queryErr := queryCtx.Err(); queryErr != nil {
			// WithTimeoutCause keeps DeadlineExceeded in Err and stores only
			// diagnostics in Cause. Preserve the public timeout classification.
			if errors.Is(queryErr, context.DeadlineExceeded) {
				return queryErr, true
			}
			if !isScopeCancellationFrom(err, queryErr) {
				return err, false
			}
			if cause := context.Cause(queryCtx); cause != nil {
				return cause, true
			}
			return queryErr, true
		}
	}

	// Cancellation is secondary only when every error leaf came from this
	// pipeline. Preserve an independent error that merely raced cancellation.
	if !isScopeCancellationFrom(err, pipelineCtx.Err()) {
		return err, false
	}
	if cause := context.Cause(pipelineCtx); cause != nil {
		err = cause
	}
	if isScopeCancellationError(err) && queryCtx != nil && queryCtx.Err() == nil {
		return nil, true
	}
	return err, true
}

func suppressRemoteRunCancelError(
	procCtx context.Context,
	queryCtx context.Context,
	err error,
) error {
	err, _ = normalizeScopeRunError(err, procCtx, queryCtx)
	return err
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
	agg, ok := node.AggList[0].Expr.(*plan.Expr_F)
	return ok && agg.F.Func.ObjName == "starcount"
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
			// 仅在测试域中按表覆盖分支估计，实际封存块和删除仍由存储层读取。
			if fault.StatusOfDomain(fault.DomainTest) {
				name := "starcount_tombstone_estimate:" + s.DataSource.SchemaName + "." + s.DataSource.RelationName
				if estimate, _, ok := fault.TriggerFaultInDomainWithContext(ctx, fault.DomainTest, name); ok {
					estimatedTombstoneRows = int(estimate)
				}
			}
			metricv2.StarcountEstimateTombstoneRowsHistogram.Observe(float64(estimatedTombstoneRows))

			if estimatedTombstoneRows > defaultStarCountTombstoneThreshold {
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
						s.StarCountMergeGroup = mergeGroup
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
				s.StarCountMergeGroup = mergeGroup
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

			tombstones, err := collectTombstones(c, node, rel, ctx, engine.Policy_CollectAllTombstones)
			if err != nil {
				return err
			}
			if err = engine.ForRangeBlockInfo(1, s.NodeInfo.Data.DataCnt(), s.NodeInfo.Data, func(blk *objectio.BlockInfo) (bool, error) {
				if hasTombstone, err2 = tombstones.HasBlockTombstone(
					ctx, &blk.BlockID, fs,
				); err2 != nil {
					return false, err2
				} else if blk.IsAppendable() || hasTombstone {
					newRelData.AppendBlockInfo(blk)
					return true, nil
				}
				if c.evalAggOptimize(node, blk, partialResults, partialResultTypes, columnMap) != nil {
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

// ivfEntriesHint is shared by local readers and remote serialization. A
// certified candidate needs its optional hint only for native entries Top-K.
// Other candidate plans rank a superset in SQL and undergo the same check.
func (s *Source) ivfEntriesHint(proc *process.Process, table *plan.TableDef) engine.FilterHint {
	if table.GetTableType() != catalog.SystemSI_IVFFLAT_TblType_Entries {
		return engine.FilterHint{}
	}
	param := s.IndexReaderParam
	if param == nil {
		param = s.node.GetIndexReaderParam()
	}
	// Only the private covered-L2 planner path sets SkipNaN on entries Top-K.
	native := param.GetSkipNaN()
	data := s.MembershipFilterBytes
	if proc != nil && proc.Ctx != nil {
		if proc.Ctx.Value(defines.IvfCandidateSearch{}) != nil && !native {
			return engine.FilterHint{}
		}
		if len(data) == 0 {
			data, _ = proc.Ctx.Value(defines.IvfMembershipFilter{}).([]byte)
		}
	}
	if len(data) == 0 {
		return engine.FilterHint{}
	}
	return engine.FilterHint{MembershipFilterBytes: data, CertifiedIVFCandidate: native}
}

// A mixed entries block can contain rows from unprobed lists. Give the native
// reader the exact list prefix before its per-block Top-K. Keeping this out of
// the scan residual lets the caller certify results if a reader skips the hint.
func ivfCandidateListPrefix(node *plan.Node, filters []*plan.Expr) *plan.Expr {
	if !node.GetIndexReaderParam().GetSkipNaN() || node.GetTableDef().GetTableType() != catalog.SystemSI_IVFFLAT_TblType_Entries ||
		len(node.RuntimeFilterProbeList) != 0 || len(node.FilterList) != 0 {
		return nil
	}
	for _, expr := range filters {
		f := expr.GetF()
		if len(f.GetArgs()) != 2 {
			continue
		}
		col := f.Args[0].GetCol()
		if col == nil || plan2.ColRefColumnName(col) != catalog.CPrimaryKeyColName {
			continue
		}
		switch f.Func.GetObjName() {
		case "prefix_eq":
			if key := f.Args[1].GetFold(); key.GetIsConst() && len(key.GetData()) != 0 {
				return expr
			}
		case "prefix_in":
			if f.Args[1].GetVec() != nil {
				return expr
			}
		}
	}
	return nil
}

func (s *Scope) buildReaders(c *Compile) (readers []engine.Reader, err error) {
	if s.DataSource != nil && s.DataSource.markGuard != nil {
		// The scan template can survive a retry while workers reset separately.
		if scan, ok := vm.GetLeafOp(s.RootOp).(*table_scan.TableScan); ok {
			scan.RuntimeFilterExprs = nil
		}
	}
	// StarCount-only path: aggOptimize already called rel.StarCount() and set PartialResults.
	// Return EmptyReaders so no data flows; MergeGroup will use PartialResults only.
	if s.StarCountOnly {
		readers = make([]engine.Reader, s.NodeInfo.Mcpu)
		for i := range readers {
			readers[i] = new(readutil.EmptyReader)
		}
		return readers, nil
	}

	// receive runtime filter and optimize the datasource.
	var runtimeFilterList []receivedRuntimeFilter
	var blockFilterList []*plan.Expr
	var emptyScan bool
	runtimeFilterList, emptyScan, err = s.waitForRuntimeFilters(c)
	if err != nil {
		return
	}
	if emptyScan {
		s.NodeInfo.Data = nil
		readers = make([]engine.Reader, s.NodeInfo.Mcpu)
		for i := range readers {
			readers[i] = new(readutil.EmptyReader)
		}
		return
	}
	for i := range s.DataSource.FilterList {
		if plan2.IsFalseExpr(s.DataSource.FilterList[i]) {
			emptyScan = true
			break
		}
	}
	if !emptyScan {
		blockFilterList, err = s.handleRuntimeFilters(c, runtimeFilterList)
		if err != nil {
			return
		}
		err = s.getRelData(c, blockFilterList)
		if err != nil {
			return
		}
	}

	if emptyScan && checkedPublishedScan(s.DataSource.node) {
		readers = make([]engine.Reader, s.NodeInfo.Mcpu)
		for i := range readers {
			readers[i] = new(readutil.EmptyReader)
		}
		return readers, nil
	}

	readerFilter := s.DataSource.FilterExpr
	if readerFilter == nil {
		// prefix_eq becomes a constant Fold after evaluating this scope's
		// block filters. Remote scopes evaluate it with their own executor.
		readerFilter = ivfCandidateListPrefix(s.DataSource.node, blockFilterList)
	}

	readerCount := s.NodeInfo.Mcpu
	if !emptyScan {
		readerCount = s.scanReaderCount(c)
	}

	switch {
	// Distributed remote workers own only their assigned persisted ranges.
	// A single remote worker owns the whole relation; using the block-reader
	// path for it would discard the in-memory sentinel instead.
	case s.IsRemote && (s.NodeInfo.CNCNT != 1 || s.DataSource.Rel == nil):
		// this cannot use c.proc.Ctx directly, please refer to `default case`.
		ctx := s.readerContext(c)
		if util.TableIsClusterTable(s.DataSource.TableDef.GetTableType()) {
			ctx = defines.AttachAccountId(ctx, catalog.System_Account)
		}
		if account := s.DataSource.readerPublication(); account != nil {
			ctx = defines.AttachAccountId(ctx, uint32(account.GetTenantId()))
		}
		hint := engine.FilterHint{}
		if tableDef := s.DataSource.TableDef; tableDef != nil {
			switch {
			case tableDef.TableType == catalog.SystemSI_IVFFLAT_TblType_Entries:
				hint = s.DataSource.ivfEntriesHint(c.proc, tableDef)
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
			readerFilter,
			s.DataSource.TableDef,
			s.NodeInfo.Data,
			readerCount,
			hint)
		if err != nil {
			return
		}
	// Reader can be generated from the relation on the executing CN.
	case s.DataSource.Rel != nil:
		ctx := s.readerContext(c)
		if s.IsRemote || checkedPublishedScan(s.DataSource.node) {
			if util.TableIsClusterTable(s.DataSource.TableDef.GetTableType()) {
				ctx = defines.AttachAccountId(ctx, catalog.System_Account)
			}
			if account := s.DataSource.readerPublication(); account != nil {
				ctx = defines.AttachAccountId(ctx, uint32(account.GetTenantId()))
			}
		}
		stats := statistic.StatsInfoFromContext(ctx)
		crs := new(perfcounter.CounterSet)
		newCtx := perfcounter.AttachS3RequestKey(ctx, crs)

		hint := s.DataSource.ivfEntriesHint(c.proc, s.DataSource.node.GetTableDef())
		// Pass runtime membership filter bytes to reader via FilterHint (for fulltext index table).
		if n := s.DataSource.node; n != nil && n.TableDef != nil &&
			catalog.IsFullTextIndexTableType(n.TableDef.TableType, n.TableDef.Name) {
			if s.IsRemote {
				hint.MembershipFilterBytes = s.DataSource.MembershipFilterBytes
			}
			if len(hint.MembershipFilterBytes) == 0 {
				hint.MembershipFilterBytes, _ = c.proc.Ctx.Value(defines.FulltextMembershipFilter{}).([]byte)
			}
		}

		readers, err = s.DataSource.Rel.BuildReaders(
			newCtx,
			c.proc,
			readerFilter,
			s.NodeInfo.Data,
			readerCount,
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
		ctx := s.readerContext(c)

		if util.TableIsClusterTable(s.DataSource.TableDef.GetTableType()) {
			ctx = defines.AttachAccountId(ctx, catalog.System_Account)
		}

		// todo:
		//  these following codes were very likely to `compile.go:compileTableScanDataSource `.
		//  I kept the old codes here without any modify. I don't know if there is one `GetRelation(txn, scanNode, scheme, table)`
		{
			n := s.DataSource.node
			if n.ScanSnapshot != nil && n.ScanSnapshot.TS != nil {
				if !n.ScanSnapshot.TS.Equal(timestamp.Timestamp{LogicalTime: 0, PhysicalTime: 0}) &&
					n.ScanSnapshot.TS.Less(c.proc.GetTxnOperator().Txn().SnapshotTS) {
					if c.proc.GetCloneTxnOperator() == nil {
						txnOp := c.proc.GetTxnOperator().CloneSnapshotOp(*n.ScanSnapshot.TS)
						c.proc.SetCloneTxnOperator(txnOp)
					}

					if n.ScanSnapshot.Tenant != nil {
						ctx = context.WithValue(ctx, defines.TenantIDKey{}, n.ScanSnapshot.Tenant.TenantID)
					}
				}
			}
		}

		var mainRds []engine.Reader

		stats := statistic.StatsInfoFromContext(ctx)
		crs := new(perfcounter.CounterSet)
		newCtx := perfcounter.AttachS3RequestKey(ctx, crs)

		hint := s.DataSource.ivfEntriesHint(c.proc, s.DataSource.node.GetTableDef())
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
			readerFilter,
			s.NodeInfo.Data,
			readerCount,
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

	readers = groupScanReaders(readers, readerCount)
	for len(readers) < s.NodeInfo.Mcpu {
		readers = append(readers, new(readutil.EmptyReader))
	}

	if !emptyScan && s.DataSource.markGuard != nil {
		s.applyMarkScanGuard(c)
	}
	return
}

func (s Scope) TypeName() string {
	return "compile.Scope"
}

func cleanupScopePipeline(p *pipeline.Pipeline, proc *process.Process, isPrepare bool, err error) error {
	if cleanupErr := p.CleanupWithError(proc, err != nil, isPrepare, err); cleanupErr != nil {
		if err == nil {
			return cleanupErr
		}
		proc.Error(proc.Ctx, "panic during pipeline cleanup", zap.Error(cleanupErr))
	}
	return err
}

// scanReaderCount applies the existing scheduling grain after static and runtime
// filters have selected the actual blocks. Worker topology and EOF counts stay
// fixed; unused workers receive EmptyReaders. Shuffle operators retain the
// original bucket owners independently of which reader produces their input.
func (s *Scope) scanReaderCount(c *Compile) int {
	n := s.NodeInfo.Mcpu
	if n <= 1 || uint64(n) > uint64(^uint32(0)>>1) || c == nil || c.pn == nil ||
		s.DataSource == nil || s.DataSource.node == nil || s.DataSource.node.Stats == nil ||
		s.DataSource.IndexReaderParam != nil {
		return n
	}
	// Other relation data can encode shuffle buckets rather than plain blocks.
	data, ok := s.NodeInfo.Data.(*readutil.BlockListRelData)
	if !ok || data.DataCnt() <= 0 || uint64(data.DataCnt()) > uint64(^uint32(0)>>1) {
		return n
	}
	stats := *s.DataSource.node.Stats
	stats.BlockNum = int32(data.DataCnt())
	return int(plan2.CalcScanDOP(int32(n), &stats, c.pn.IsPrepare))
}

// groupScanReaders transfers every backend reader to exactly one worker. Some
// backends return one reader for an empty scan; partitions can return multiples
// of the requested count. Balanced contiguous groups handle both forms without
// dropping readers or changing the order of a partition's existing groups.
func groupScanReaders(readers []engine.Reader, n int) []engine.Reader {
	if len(readers) <= n {
		for len(readers) < n {
			readers = append(readers, new(readutil.EmptyReader))
		}
		return readers
	}
	groups := make([]engine.Reader, 0, n)
	size, extra := len(readers)/n, len(readers)%n
	start := 0
	for i := 0; i < n; i++ {
		end := start + size
		if i < extra {
			end++
		}
		if end-start == 1 {
			groups = append(groups, readers[start])
		} else {
			groups = append(groups, readutil.NewMergeReader(readers[start:end]))
		}
		start = end
	}
	return groups
}
