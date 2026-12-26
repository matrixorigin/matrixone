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

package group

import (
	"context"
	"math"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/system"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/hashtable"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashjoin"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/shuffle"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const (
	// we use this size as preferred output batch size, which is typical
	// in MO.
	aggBatchSize = aggexec.AggBatchSize

	// we use this size as pre-allocated size for hash table.
	aggHtPreAllocSize = 1024

	// Aggregate spill keeps the historical fanout: aggregate state makes each
	// record relatively expensive, while partial aggregation usually keeps a
	// first-level bucket below the resident capacity. DISTINCT has no aggregate
	// state and can retain almost every input row, so use a wider first pass to
	// avoid rewriting every bucket at the next level. Its optional per-bucket
	// writer buffers remain bounded to at most 4 MiB in total.
	spillNumBuckets         = 32
	spillMaskBits           = 5 // log2(spillNumBuckets)
	spillDistinctNumBuckets = 64
	spillDistinctMaskBits   = 6 // log2(spillDistinctNumBuckets)
	spillMaxNumBuckets      = spillDistinctNumBuckets
	spillMaxPass            = 3
	spillIOBufSize          = 1024 * 1024 // 1 MiB read-ahead buffer for spill file reads
	spillWrBufSize          = 64 * 1024   // 64 KiB bounded buffer per open spill bucket
)

func (ctr *container) spillPartitionCount() int {
	if len(ctr.aggList) == 0 {
		return spillDistinctNumBuckets
	}
	return spillNumBuckets
}

func hasInactiveGroupingColumn(flags []bool) bool {
	for _, flag := range flags {
		if !flag {
			return true
		}
	}
	return false
}

// ProducesGroupingSets reports whether this group emits grouping-set rows, in
// which a rolled-up key is a NULL constant regardless of its declared type.
// Its hash table must therefore keep NULL keys. MergeGroup must know this from
// the plan: an individual partial can contain only the fully active grouping
// set and therefore carry no rolled-up NULLs even though later partials do.
func (group *Group) ProducesGroupingSets() bool {
	return group != nil &&
		(group.DynamicGrouping || hasInactiveGroupingColumn(group.GroupingFlag))
}

func (group *Group) Prepare(proc *process.Process) (err error) {
	group.releaseMembership()
	group.diagnosticsLogged = false
	group.ctr.state = vm.Build
	if group.ctr.mp != nil {
		group.ctr.free(proc.Mp())
	}
	group.ctr.groupConcatSourceRowsUntrusted = proc != nil &&
		!proc.GroupConcatSourceRowProvenanceTrusted()
	// The ordered ROLLUP executor writes each aggregate's result into its
	// output column itself, so it runs the query's aggregates as they are. It
	// has no merge stage that would need the same list.
	group.ctr.aggPlan = aggexec.GroupAggregates{Run: group.Aggs}
	if !group.SortRollup {
		group.ctr.aggPlan = aggexec.PlanGroupAggregates(group.Aggs, colexec.RepeatableExpression)
	}
	group.ctr.aggExprs = group.ctr.aggPlan.Run
	group.prepareMembership()
	group.ctr.warningRetentionLimit = process.WarningDiagnosticRetentionLimitForProcess(proc)
	group.ctr.warningRetentionSet = true
	group.ctr.groupConcatWarnings.SetWarningBudget(
		process.WarningDiagnosticBudgetForProcess(proc))
	group.ctr.mp = mpool.MustNewNoLock("group_mpool")
	group.ctr.hr.HugePages = proc.HugePagesEnabled()
	if group.ctr.allocationAccount != nil {
		if err = group.ctr.mp.BindAllocationAccount(
			group.ctr.allocationAccount,
		); err != nil {
			return err
		}
		group.ctr.budget, err = proc.GetExecutionResourceBudget()
		if err != nil {
			return err
		}
		if err = group.ctr.bindAllocationViews(proc); err != nil {
			return err
		}
		if err = group.ctr.installRecoveryCapacity(); err != nil {
			return err
		}
	}
	group.ctr.timeZone = proc.Base.SessionInfo.TimeZone

	// debug,
	// group.ctr.mp.EnableDetailRecording()

	if group.OpAnalyzer != nil {
		group.OpAnalyzer.Reset()
	}
	group.OpAnalyzer = process.NewAnalyzer(group.GetIdx(), group.IsFirst, group.IsLast, "group")

	// Ordered aggregate setup consumes the effective spill threshold. Set it
	// before preparing aggregate executors so the first execution behaves the
	// same as a reused prepared operator.
	group.ctr.setSpillMem(group.SpillMem)
	group.ctr.setGroupByHashKey(group.GroupByHashKey)
	if len(group.GroupByHashKey) > 0 &&
		(group.DynamicGrouping || hasInactiveGroupingColumn(group.GroupingFlag)) {
		return moerr.NewInternalErrorNoCtx("group-by hash key cannot be used with grouping sets")
	}
	if err = group.ctr.validateGroupByHashKey(len(group.GroupBy)); err != nil {
		return err
	}

	if err = group.prepareGroupAndAggArg(proc); err != nil {
		return err
	}
	if group.SortRollup {
		if group.DynamicGrouping || hasInactiveGroupingColumn(group.GroupingFlag) {
			return moerr.NewInternalErrorNoCtx("sort rollup does not support dynamic grouping metadata")
		}
		if err = group.prepareSortRollup(proc); err != nil {
			return err
		}
	}

	if err = group.PrepareProjectionWithAllocation(
		proc, group.ctr.expressionAllocation); err != nil {
		return err
	}

	return nil
}

// hashKeyExprs are the expressions of the Group's hash keys.
func (group *Group) hashKeyExprs() []*plan.Expr {
	if len(group.GroupByHashKey) == 0 {
		return group.GroupBy
	}
	exprs := make([]*plan.Expr, len(group.GroupByHashKey))
	for i, idx := range group.GroupByHashKey {
		exprs[i] = group.GroupBy[idx]
	}
	return exprs
}

// PartialHashMode is the hash mode and key nullability of the Group's
// partial results. The MergeGroup that takes them is given these values.
func (group *Group) PartialHashMode() (int32, bool) {
	mtyp, _, nullable := group.hashMode()
	return mtyp, nullable
}

// hashMode returns the Group's hash mode, key width and key nullability: H0
// without hash keys, H8 when fixed-length keys fit in eight bytes, and HStr
// otherwise. A rolled-up key is a NULL constant even when its expression is
// NOT NULL.
func (group *Group) hashMode() (mtyp int32, keyWidth int32, nullable bool) {
	keys := group.hashKeyExprs()
	nullable = group.ProducesGroupingSets()
	for _, expr := range keys {
		nullable = nullable || !expr.Typ.NotNullable
	}
	compactHashKey := true
	for _, expr := range keys {
		if types.T(expr.Typ.Id).FixedLength() < 0 {
			// IntHashMap has one eight-byte slot per key and cannot encode
			// field boundaries for variable-length composite keys. Keep all
			// variable-length keys on the length-delimited HStr codec, even
			// when their declared width happens to fit in eight bytes.
			compactHashKey = false
		}
		width := GetKeyWidth(types.T(expr.Typ.Id), expr.Typ.Width, nullable)
		// Width only selects the hash-key codec. A LONGTEXT key plus its
		// NULL marker already exceeds int32; wrapping a composite width can
		// misclassify real keys as H0 or H8. Saturate wide estimates
		// while preserving exact widths for the eight-byte fast path.
		if width < 0 || width > math.MaxInt32-int(keyWidth) {
			keyWidth = math.MaxInt32
		} else {
			keyWidth += int32(width)
		}
	}
	switch {
	case len(keys) == 0:
		mtyp = H0
	case compactHashKey && keyWidth <= 8:
		mtyp = H8
	default:
		mtyp = HStr
	}
	return mtyp, keyWidth, nullable
}

// A private final group can use the tag-bearing cell without changing
// PartialHashMode, the merge protocol, or any output vector.
func (group *Group) useNullableCells() bool {
	if !group.NeedEval || group.AnyDistinctAgg() || group.ctr.mtyp != HStr || !group.ctr.keyNullable || group.ProducesGroupingSets() ||
		len(group.GroupByHashKey) != 0 || group.MembershipThreshold != 0 || group.SortRollup || len(group.GroupBy) == 0 {
		return false
	}
	width := 0
	for _, expr := range group.GroupBy {
		id := types.T(expr.Typ.Id)
		if !id.IsInteger() || id.FixedLength() <= 0 || id.FixedLength() > 8-width {
			return false
		}
		width += id.FixedLength()
	}
	return true
}

func (group *Group) prepareGroupAndAggArg(proc *process.Process) (err error) {
	needMakeAggArg := true
	if len(group.ctr.aggArgEvaluate) == len(group.ctr.aggExprs) {
		needMakeAggArg = false
		for i := range group.ctr.aggArgEvaluate {
			if len(group.ctr.aggArgEvaluate[i].Vec) != len(group.ctr.aggExprs[i].GetArgExpressions()) {
				needMakeAggArg = true
				break
			}
		}
	}
	// The keys and the aggregate arguments share their value picks f(x).k,
	// so they are built together.
	if !needMakeAggArg && len(group.ctr.groupByEvaluate.Executor) == len(group.GroupBy) {
		group.ctr.groupByEvaluate.ResetForNextQuery()
		for i := range group.ctr.aggArgEvaluate {
			group.ctr.aggArgEvaluate[i].ResetForNextQuery()
		}
		group.ctr.aggArgShared.ResetForNextQuery()
	} else {
		needMakeAggArg = true
		exprs := slices.Clone(group.GroupBy)
		for i, ag := range group.ctr.aggExprs {
			if group.ctr.aggPlan.ArgumentSource(i) == i {
				exprs = append(exprs, ag.GetArgExpressions()...)
			}
		}
		group.ctr.valuePicks = colexec.BindValuePicks(exprs...)
		for _, expr := range group.hashKeyExprs() {
			if expr.Typ.Id == int32(types.T_tuple) {
				return moerr.NewInternalErrorNoCtx("tuple is not supported as group by column")
			}
		}
		group.ctr.mtyp, group.ctr.keyWidth, group.ctr.keyNullable = group.hashMode()
		group.ctr.nullableCells = group.useNullableCells()

		// create group by evaluate
		group.ctr.groupByEvaluate.Free()
		group.ctr.groupByEvaluate, err = colexec.MakeEvalVectorSharingValues(
			proc,
			group.GroupBy,
			group.ctr.expressionAllocation,
			group.ctr.valuePicks,
		)
		if err != nil {
			return err
		}
	}

	if group.ctr.mtyp == H0 {
		// no group by, only one group, always create the dummy group by batch.
		if len(group.ctr.groupByBatches) == 0 {
			groupByBatch, err := group.ctr.createNewGroupByBatch(
				group.ctr.groupByEvaluate.Vec,
				1,
			)
			if err != nil {
				return err
			}
			group.ctr.groupByBatches = append(
				group.ctr.groupByBatches,
				groupByBatch,
			)
			group.ctr.groupByBatches[0].SetRowCount(1)
		}
	}

	if needMakeAggArg {
		for i := range group.ctr.aggArgEvaluate {
			group.ctr.aggArgEvaluate[i].Free()
		}
		group.ctr.aggArgShared = nil
		group.ctr.aggArgEvaluate = make([]colexec.ExprEvalVector, 0, len(group.ctr.aggExprs))
		// roots and slots are the arguments evaluated here, and their
		// executors: an aggregate that uses another's evaluation has none.
		var roots []*plan.Expr
		var slots []*colexec.ExpressionExecutor
		for i, ag := range group.ctr.aggExprs {
			if group.ctr.aggPlan.ArgumentSource(i) != i {
				// Only the vectors, which the evaluation copies from the
				// aggregate whose evaluation of the arguments this one uses.
				group.ctr.aggArgEvaluate = append(group.ctr.aggArgEvaluate, colexec.ExprEvalVector{
					Vec: make([]*vector.Vector, len(ag.GetArgExpressions())),
				})
				continue
			}
			e, err := colexec.MakeEvalVectorSharingValues(
				proc,
				ag.GetArgExpressions(),
				group.ctr.expressionAllocation,
				group.ctr.valuePicks,
			)
			if err != nil {
				return err
			}
			group.ctr.aggArgEvaluate = append(group.ctr.aggArgEvaluate, e)
			roots = append(roots, ag.GetArgExpressions()...)
		}
		for i := range group.ctr.aggArgEvaluate {
			for j := range group.ctr.aggArgEvaluate[i].Executor {
				slots = append(slots, &group.ctr.aggArgEvaluate[i].Executor[j])
			}
		}
		// Every argument is evaluated on every input batch, without a
		// selection: what they have in common is evaluated once per batch.
		group.ctr.aggArgShared = colexec.ShareCommonSubexpressions(roots, slots)
		group.ctr.aggArgShared.Specialize(colexec.FuseDecimalAggregateArgument)
		for i, root := range roots {
			*slots[i] = colexec.FuseDecimalAggregateArgument(root, *slots[i])
		}
	}

	// have not generated aggList agg exec yet, lets do it.
	if len(group.ctr.aggExprs) > 0 {
		if len(group.ctr.aggList) == len(group.ctr.aggExprs) {
			// The aggregates keep their user-defined aggregates' programs.
			for _, p := range group.ctr.udas {
				if p != nil {
					p.Reset(proc)
				}
			}
			for _, ag := range group.ctr.aggList {
				ag.Free()
				if group.ctr.mtyp == H0 {
					if err := ag.GroupGrow(1); err != nil {
						return err
					}
				}
			}
		} else {
			if err = group.ctr.prepareUdas(proc); err != nil {
				return err
			}
			group.ctr.aggList, err = group.ctr.makeAggList(group.ctr.aggExprs)
			if err != nil {
				return err
			}
		}
	}
	for _, agg := range group.ctr.aggList {
		aggexec.ConfigureGroupConcatTimeZone(agg, group.ctr.timeZone)
	}
	group.configureH0OrderedAggSpill(proc)

	return nil
}

// HasVariableLengthKey reports whether a hash key contains a type whose
// physical representation is not fixed-width. Such keys require HStr's
// length-delimited encoding when more than one column participates in the
// key; an eight-byte IntHashMap slot cannot preserve their boundaries.
func HasVariableLengthKey(exprs []*plan.Expr) bool {
	for _, expr := range exprs {
		if expr != nil && types.T(expr.Typ.Id).FixedLength() < 0 {
			return true
		}
	}
	return false
}

func GetKeyWidth(id types.T, width0 int32, nullable bool) (width int) {
	if id.FixedLength() < 0 {
		width = 128
		if width0 > 0 {
			width = int(width0)
		}

		if id == types.T_array_float32 {
			width *= 4
		}
		if id == types.T_array_float64 {
			width *= 8
		}
		if id == types.T_array_bf16 || id == types.T_array_float16 {
			width *= 2
		}
		if f, ok := id.BlockScaledFormat(); ok {
			width = types.BlockScaledCellSize(f, width)
		}
		// T_array_int8 / T_array_uint8 are 1 byte/element -> width unchanged
		// (width0 already counts).
	} else {
		width = id.TypeLen()
	}

	if nullable {
		width++
	}
	return width
}

// A repeated match can use a resident group only while the child is
// probing this same build. Recheck the resident state after every flush.
func (group *Group) nextInput(proc *process.Process) (vm.CallResult, int, error) {
	child := group.GetChildren(0)
	if j, ok := child.(*hashjoin.HashJoin); ok && group.ctr.mtyp == H8 && !group.ctr.keyNullable &&
		!group.ctr.isSpilling() && len(group.ctr.spillBkts) == 0 &&
		group.membership == nil && len(group.GroupBy) == 1 &&
		len(group.GroupByHashKey) == 0 && !group.ProducesGroupingSets() && len(group.Aggs) == 1 && len(group.ctr.aggList) == 1 {
		a := &group.Aggs[0]
		if (a.GetAggID() == aggexec.AggIdOfMin || a.GetAggID() == aggexec.AggIdOfMax) && !a.IsDistinct() &&
			len(a.GetExtraConfig()) == 0 && len(a.GetArgExpressions()) == 1 {
			// Reset retains the iterator but detaches its hash table.
			// Lend it only once this execution owns a resident map.
			var groups hashmap.Iterator
			if !group.ctr.hr.IsEmpty() {
				groups = group.ctr.hr.TxnItr
			}
			return j.CallWithExtremum(proc, group.OpAnalyzer, group.GroupBy[0], a.GetArgExpressions()[0], groups, group.ctr.aggList[0])
		}
	}
	r, err := vm.ChildrenCall(child, proc, group.OpAnalyzer)
	return r, 0, err
}

// main entry of the group operator.
func (group *Group) Call(
	proc *process.Process,
) (callResult vm.CallResult, callErr error) {
	defer func() {
		callErr = hashbuild.TerminalBudgetErrorForOperator(proc.Ctx, "group", callErr)
	}()
	if group.SortRollup {
		return group.callSortRollup(proc)
	}
	var err error

	var isCancel bool
	if err, isCancel = vm.CancelCheck(proc); isCancel {
		return vm.CancelResult, err
	}

	switch group.ctr.state {
	case vm.Build, vm.EvalReset:
		if group.ctr.state == vm.EvalReset {
			group.ctr.resetForSpill()
			group.ctr.state = vm.Build
		}
		if err = group.ctr.ensureMemoryGrowthParticipant(system.GoMaxProcs()); err != nil {
			return vm.CancelResult, err
		}

		// receive all data, loop till exhuasted.
		for !group.ctr.inputDone {
			r, folded, err := group.nextInput(proc)
			if err != nil {
				return vm.CancelResult, err
			}
			if r.Status == vm.ExecYield {
				return r, nil
			}

			// all handled, going to eval mode.
			//
			// XXX: Note that this test, r.Batch == nil is treated as ExecStop.
			// I am not sure this is correct, but our code depends on this.
			// Esp, some table function will produce ExecNext result with nil
			// batch as end of data.   Shuffle, on the otherhand may product
			// more batches after sending a ExecStop result.
			//
			// if r.Status == vm.ExecStop || r.Batch == nil {
			if r.Batch == nil {
				group.ctr.state = vm.Eval
				group.ctr.inputDone = true
			}

			if r.Batch == nil || r.Batch.IsEmpty() && folded == 0 {
				continue
			}

			if len(group.ctr.aggList) != len(group.ctr.aggExprs) {
				group.ctr.aggList, err = group.ctr.makeAggList(group.ctr.aggExprs)
				if err != nil {
					return vm.CancelResult, err
				}
			}

			group.ctr.skippedGroups = 0
			if child, ok := group.GetChildren(0).(colexec.SkippedGroupCounter); ok {
				group.ctr.skippedGroups = child.TakeSkippedGroups()
			}

			// build one batch.
			var needSpill bool
			input := r.Batch
			if group.membership != nil {
				input = group.filterMembership(input)
				if input == nil {
					continue
				}
			}
			needSpill, err = group.buildWithPrefix(proc, input, uint64(folded))
			if err != nil {
				return vm.CancelResult, err
			}

			if needSpill {
				// we need to spill the data to disk.
				if group.NeedEval {
					if bytes, rows, err := group.ctr.spillDataToDisk(proc, group.OpAnalyzer, nil); err != nil {
						return vm.CancelResult, err
					} else {
						group.OpAnalyzer.Spill(bytes)
						group.OpAnalyzer.SpillRows(rows)
					}
					// continue the loop, to receive more data.
				} else {
					// break the loop, output the intermediate result.
					// set state to Eval, so that we can output ALL
					// the intermediate result.
					group.ctr.state = vm.Eval
					break
				}
			}
		}

		if group.ctr.inputDone {
			// EOF and cancellation can arrive in the same child call. Observe
			// cancellation before flushing or reloading spill state.
			if err, isCancel = vm.CancelCheck(proc); isCancel {
				return vm.CancelResult, err
			}
			if err = group.ensureRuntimeEmptyGroupingSet(); err != nil {
				return vm.CancelResult, err
			}
		}

		// spilling -- spill whatever left in memory, and load first spilled bucket.
		if group.ctr.isSpilling() {
			if bytes, rows, err := group.ctr.spillDataToDisk(proc, group.OpAnalyzer, nil); err != nil {
				return vm.CancelResult, err
			} else {
				group.OpAnalyzer.Spill(bytes)
				group.OpAnalyzer.SpillRows(rows)
			}
			// Only final evaluation may reduce exact keys to cardinalities.
			// Partials retain identities for downstream DISTINCT deduplication.
			if group.NeedEval && group.ctr.distinctSpill != nil && group.ctr.mtyp != H0 {
				if err = group.ctr.prepareGroupedDistinctContributions(proc); err != nil {
					return vm.CancelResult, err
				}
			}
			if _, err = group.ctr.loadSpilledData(proc, group.OpAnalyzer, group.ctr.aggExprs); err != nil {
				return vm.CancelResult, err
			}
		}
		if group.NeedEval && group.ctr.inputDone {
			if err = group.ctr.finalizeExactCountDistinct(
				proc, group.OpAnalyzer); err != nil {
				return vm.CancelResult, err
			}
		}
		if !group.NeedEval && group.ctr.state != vm.Build {
			group.ctr.releaseMemoryGrowthParticipant()
		}

		return group.outputOneBatch(proc)

	case vm.Eval:
		return group.outputOneBatch(proc)

	case vm.End:
		return vm.CancelResult, nil
	}

	err = moerr.NewInternalError(proc.Ctx, "bug: unknown group state")
	return vm.CancelResult, err
}

// ensureRuntimeEmptyGroupingSet preserves the one-row identity of a legacy
// all-rolled grouping-set branch. It applies to both final and partial Group:
// partial empty states merge idempotently, while a single-stage Group emits
// the SQL result directly.
func (group *Group) ensureRuntimeEmptyGroupingSet() error {
	if group.DynamicGrouping || len(group.GroupBy) == 0 ||
		len(group.GroupingFlag) != len(group.GroupBy) ||
		len(group.ctr.groupByBatches) > 0 || group.ctr.isSpilling() {
		return nil
	}
	for _, active := range group.GroupingFlag {
		if active {
			return nil
		}
	}

	groupTypes := group.ctr.groupByEvaluate.Typ
	if len(groupTypes) != len(group.GroupBy) {
		return moerr.NewInternalErrorNoCtx(
			"invalid empty grouping-set group metadata")
	}
	output, err := group.ctr.newRuntimeEmptyGroupingSetBatch(groupTypes, nil)
	if err != nil {
		return err
	}
	if len(group.ctr.aggList) != len(group.ctr.aggExprs) {
		group.ctr.aggList, err = group.ctr.makeAggList(group.ctr.aggExprs)
		if err != nil {
			group.ctr.cleanGroupBatch(output)
			return err
		}
	}
	for _, agg := range group.ctr.aggList {
		if err = agg.GroupGrow(1); err != nil {
			group.ctr.cleanGroupBatch(output)
			return err
		}
	}
	group.ctr.groupByTypes = append(group.ctr.groupByTypes[:0], groupTypes...)
	group.ctr.groupByBatches = append(group.ctr.groupByBatches, output)
	return nil
}

func (ctr *container) existingStringGroup(id uint64) ([]byte, bool) {
	if id/aggBatchSize >= uint64(len(ctr.groupByBatches)) {
		return nil, false
	}
	bat := ctr.groupByBatches[id/aggBatchSize]
	row := int(id % aggBatchSize)
	if row >= bat.RowCount() {
		return nil, false
	}
	return bat.Vecs[0].GetBytesAt(row), true
}

func (ctr *container) previewGroups(start, count int, keys []*vector.Vector, hashes []uint64) error {
	hr := &ctr.hr
	if ctr.portableStringGroups {
		return hashmap.PreviewStringGroups(hr.TxnItr, keys[0], start, count, hashes, hr.Hash.GroupCount(), ctr.existingStringGroup, &hr.insertPlan)
	}
	if ctr.nullableCells {
		return hashmap.PreviewNullableGroups(hr.TxnItr, start, count, keys, hr.Hash.GroupCount(), &hr.insertPlan)
	}
	return hr.TxnItr.PreviewInsert(start, count, keys, hr.Hash.GroupCount(), &hr.insertPlan)
}

func (group *Group) buildOneBatch(proc *process.Process, bat *batch.Batch) (bool, error) {
	return group.buildWithPrefix(proc, bat, 0)
}

// The prefix has already updated existing groups. Count it with the
// materialized tail for the same spill boundary, even when the tail is empty.
func (group *Group) buildWithPrefix(proc *process.Process, bat *batch.Batch, folded uint64) (bool, error) {
	if folded > 0 {
		stats := group.OpAnalyzer.GetOpStats()
		stats.InputRows += int64(folded)
		stats.AddExtraStat("GroupResidentExtremumRows", int64(folded))
		group.GetChildren(0).GetOperatorBase().OpAnalyzer.GetOpStats().OutputRows += int64(folded)
	}
	var err error
	inputRowBase := group.ctr.inputRowCount
	if group.hasGroupConcat() && bat != nil && bat.RowCount() > 0 {
		inputRowBase = proc.NextGroupConcatInputRowBase(
			group.Idx, uint64(bat.RowCount()))
	}

	// without group by, there is only one group.
	if group.ctr.mtyp == H0 {
		if err = group.evaluateBuildInput(proc, bat); err != nil {
			return false, err
		}
		// COUNT(*) is row-count only.  Projection-pruned joins can represent a
		// very large number of matches with one zero-column batch, so consuming
		// it a UnitLimit-sized slice at a time would recreate the materialization
		// cost that the join avoided.
		if len(group.ctr.aggList) == 1 &&
			group.ctr.aggList[0].AggID() == aggexec.AggIdOfCountStar &&
			len(group.ctr.aggArgEvaluate) == 1 &&
			len(group.ctr.aggArgEvaluate[0].Vec) > 0 {
			if err = group.ctr.aggList[0].BulkFill(
				0, group.ctr.aggArgEvaluate[0].Vec,
			); err != nil {
				return false, err
			}
			group.ctr.inputRowCount += uint64(bat.RowCount())
			group.OpAnalyzer.SetMemUsed(group.ctr.memUsed())
			return false, nil
		}
		// note that in prepare we already called GroupGrow(1) for each agg.
		var oneGroup [hashmap.UnitLimit]uint64
		for i := range oneGroup {
			oneGroup[i] = 1
		}
		for offset := 0; offset < bat.RowCount(); offset += hashmap.UnitLimit {
			n := min(hashmap.UnitLimit, bat.RowCount()-offset)
			groups := oneGroup[:n]
			for {
				for i, agg := range group.ctr.aggList {
					if err = agg.PreflightBatchFill(
						offset, groups, group.ctr.aggArgEvaluate[i].Vec); err != nil {
						break
					}
				}
				if err != nil {
					if retried, retryErr := group.retryBuildBatchAfterCapacity(
						proc, err); retried {
						err = nil
						continue
					} else {
						return false, retryErr
					}
				}
				counts := group.rowCounts(groups, 1)
				for i, agg := range group.ctr.aggList {
					aggexec.SetGroupConcatInputRowBase(agg, inputRowBase)
					if err = group.batchFillAgg(i, offset, groups, counts); err != nil {
						return false, err
					}
				}
				break
			}
			shouldDrain, err := group.ctr.shouldDrainExactCountDistinct()
			if err != nil {
				return false, err
			}
			if shouldDrain {
				if _, err := group.ctr.drainExactCountDistinct(
					proc, group.OpAnalyzer); err != nil {
					return false, err
				}
			}
		}
		group.ctr.inputRowCount += uint64(bat.RowCount())
		group.OpAnalyzer.SetMemUsed(group.ctr.memUsed())
		return false, nil
	} else {
		// here is a strange loop.   our hash table exposed something called
		// hashmap.UnitLimit -- which limits per iteration insert mini batch size.
		count := bat.RowCount()
		var hashes []uint64
		if group.NumChildren() == 1 {
			if child, ok := group.GetChildren(0).(*shuffle.Shuffle); ok {
				hashes, group.ctr.portableStringGroups = child.GroupHashes(bat)
			}
		}
		var hashBytesBefore int64
		var compactHitRows, directIndexRows int64
		// skippedCounted: this hash table knows the groups skipped up to here.
		// One that is built within the batch, after a spill, does not.
		skippedCounted := false
		compactEligible := !group.ctr.portableStringGroups && !group.ProducesGroupingSets() &&
			compactGroupExpressions(group.GroupBy)
		if !group.ctr.hr.IsEmpty() {
			hashBytesBefore = group.ctr.hr.Hash.Size()
		}
		if count > 0 {
			if err = group.evaluateBuildInput(proc, bat); err != nil {
				// A failed expression may already have side effects. There is
				// no general safe way to replay a partially evaluated batch.
				return false, err
			}
		}
		for i := 0; i < count; i += hashmap.UnitLimit {
			n := min(count-i, hashmap.UnitLimit)
			var preview groupInsertPreview
			// Only dynamic grouping needs to mask synthetic rows. Passing this
			// scratch to aggregate interfaces makes it escape, so ordinary GROUP
			// BY must not allocate a row-sized array for every input chunk.
			var aggregateGroupScratch []uint64
			if group.DynamicGrouping {
				aggregateGroupScratch = make([]uint64, n)
			}
			for {
				err = nil
				if group.ctr.hr.IsEmpty() {
					skippedCounted = false
					err = group.ctr.buildInputHashTable(proc.Ctx, group.OpAnalyzer)
					if err == nil {
						hashBytesBefore = group.ctr.hr.Hash.Size()
					}
				}
				if err == nil {
					hashKeyVecs := group.ctr.hashKeyVectors(
						group.ctr.groupByEvaluate.Vec)
					var compact bool
					if compactEligible {
						preview, compact, err = group.ctr.previewCompactGroups(hashKeyVecs, i, n)
					}
					if err == nil && !compact {
						err = group.ctr.previewGroups(i, n, hashKeyVecs, hashes)
						if err == nil {
							preview.values = group.ctr.hr.insertPlan.Values()
							preview.inserted = group.ctr.hr.insertPlan.Inserted()
							preview.newGroups = int(group.ctr.hr.insertPlan.NewGroups())
						}
					}
					if err == nil && preview.newGroups > 0 {
						var growth uint64
						growth, err = group.ctr.recoveryCapacityGrowth(preview.newGroups)
						if err == nil {
							var spill bool
							spill, err = group.ctr.needAdaptiveSpillForChunk(
								group.OpAnalyzer, growth)
							if err == nil && spill {
								if retried, retryErr := group.retryBuildBatchAfterCapacity(
									proc, mpool.ErrAllocationAccountCapacity); !retried {
									return false, retryErr
								}
								continue
							}
						}
					}
					// Reserve only for the groups the immutable preview proved this
					// unit will publish. Rejection is still before hash/key/aggregate
					// mutation, so the resident prefix can be spilled and this same
					// input offset retried without duplication.
					if err == nil &&
						!group.ctr.recoveryCapacityCovers(preview.newGroups) {
						err = group.ctr.ensureRecoveryCapacity(
							preview.newGroups,
							group.OpAnalyzer,
						)
					}
					if err == nil {
						err = group.ctr.hr.Hash.PreAlloc(
							uint64(preview.newGroups))
					}
					if err == nil {
						err = group.ctr.preflightBuildChunk(
							group.ctr.groupByEvaluate.Vec, i, n,
							preview.inserted, preview.newGroups)
					}
					if err == nil {
						aggregateGroups := preview.values[:n]
						if group.DynamicGrouping {
							aggregateGroups, err = dynamicGroupingAggregateGroups(
								bat, i, aggregateGroups, aggregateGroupScratch[:n])
						}
						if err == nil {
							for j, agg := range group.ctr.aggList {
								if err = agg.PreflightBatchFill(
									i, aggregateGroups,
									group.ctr.aggArgEvaluate[j].Vec); err != nil {
									break
								}
							}
						}
					}
				}
				if err != nil {
					group.ctr.cancelGroupByPreflights()
				}
				if err == nil {
					if skipped := group.ctr.skippedGroups; skipped > 0 && !skippedCounted {
						if h, ok := group.ctr.hr.Hash.(*hashmap.IntHashMap); ok {
							h.AddSkippedGroups(skipped)
						}
						skippedCounted = true
					}
					vals, more, insertErr := group.ctr.commitGroupByChunk(
						group.ctr.groupByEvaluate.Vec, i, n, preview)
					if insertErr != nil {
						if !isGroupPrePublicationError(insertErr) {
							return false, insertErr
						}
						group.ctr.cancelGroupByPreflights()
						err = insertErr
					} else {
						if more > 0 {
							for _, agg := range group.ctr.aggList {
								if growErr := agg.GroupGrow(more); growErr != nil {
									return false, growErr
								}
							}
						}
						aggregateGroups := vals[:n]
						if group.DynamicGrouping {
							aggregateGroups, err = dynamicGroupingAggregateGroups(
								bat, i, aggregateGroups, aggregateGroupScratch[:n])
							if err != nil {
								return false, err
							}
						}
						counts := group.rowCounts(aggregateGroups, int(group.ctr.hr.Hash.GroupCount()))
						for j, agg := range group.ctr.aggList {
							aggexec.SetGroupConcatInputRowBase(agg, inputRowBase)
							if err = group.batchFillAgg(j, i, aggregateGroups, counts); err != nil {
								return false, err
							}
						}
						if group.membership != nil {
							group.observeMembership(i, aggregateGroups)
						}
						if preview.existingOnly {
							compactHitRows += int64(n)
						} else {
							group.ctr.hr.publishCompactGroups(vals[:n])
						}
						// Count a chunk once, when it commits. It used the direct
						// index if its keys are still there: a commit that outgrows
						// the index moves them to the hash table and publishes there.
						if h, ok := group.ctr.hr.Hash.(*hashmap.IntHashMap); ok && h.DirectIndexed() {
							directIndexRows += int64(n)
						}
						break
					}
				}
				if retried, retryErr := group.retryBuildBatchAfterCapacity(proc, err); retried {
					continue
				} else {
					return false, retryErr
				}
			}
		} // end of mini batch for loop

		if group.ctr.portableStringGroups && hashes != nil {
			group.OpAnalyzer.GetOpStats().AddExtraStat("GroupReusedHashRows", int64(count))
		}
		if compactHitRows > 0 {
			group.OpAnalyzer.GetOpStats().AddExtraStat("GroupCompactLookupRows", compactHitRows)
		}
		if directIndexRows > 0 {
			group.OpAnalyzer.GetOpStats().AddExtraStat("GroupDirectIndexRows", directIndexRows)
		}
		observeHashGrowth(group.OpAnalyzer.GetOpStats(), "GroupHashBuild", hashBytesBefore, group.ctr.hr.Hash.Size())
		// Prefer subdividing eligible exact DISTINCT keys before generic Group
		// spill. A hot group's key set can make progress only on this axis.
		shouldDrain, err := group.ctr.shouldDrainExactCountDistinct()
		if err != nil {
			return false, err
		}
		if shouldDrain {
			if _, err := group.ctr.drainExactCountDistinct(
				proc, group.OpAnalyzer); err != nil {
				return false, err
			}
		}
		// Compact group state may still require existing group-hash spill. Before
		// its first record is written, move every eligible exact key to the
		// independent spool so no pre-activation hot-group record can survive.
		// Spill replay may split one logical batch into dozens of tiny
		// records. Use the existing chunk check between normal-sized input
		// boundaries: growth and the hard ledger still check every allocation.
		rows := folded + uint64(bat.RowCount())
		refresh := rows >= colexec.DefaultBatchSize-inputRowBase%colexec.DefaultBatchSize
		needSpill, err := group.ctr.shouldSpillAtBoundary(group.OpAnalyzer, refresh, group.NeedEval)
		if err != nil {
			return false, err
		}
		if needSpill && group.ctr.distinctSpill == nil {
			hasDistinct, err := group.ctr.hasExactCountDistinctArguments()
			if err != nil {
				return false, err
			}
			if hasDistinct {
				if _, err := group.ctr.drainExactCountDistinct(
					proc, group.OpAnalyzer); err != nil {
					return false, err
				}
				needSpill, err = group.ctr.shouldSpillAtBoundary(group.OpAnalyzer, true, group.NeedEval)
				if err != nil {
					return false, err
				}
			}
		}
		group.ctr.inputRowCount += rows
		return needSpill, nil
	}
}

func (group *Group) hasGroupConcat() bool {
	for _, agg := range group.Aggs {
		if agg.GetAggID() == aggexec.AggIdOfGroupConcat {
			return true
		}
	}
	return false
}

func dynamicGroupingAggregateGroups(
	bat *batch.Batch,
	offset int,
	groups []uint64,
	scratch []uint64,
) ([]uint64, error) {
	markerPos := len(bat.Vecs) - 2
	if markerPos < 0 || len(scratch) < len(groups) {
		return nil, moerr.NewInvalidInputNoCtx("dynamic grouping input is missing its aggregate marker")
	}
	marker := bat.Vecs[markerPos]
	if marker == nil || marker.GetType().Oid != types.T_bool || offset < 0 || offset+len(groups) > marker.Length() {
		return nil, moerr.NewInvalidInputNoCtx("invalid dynamic grouping aggregate marker")
	}
	if len(groups) == 0 {
		return groups, nil
	}

	// Projection produces constant markers, while shuffle can materialize them.
	// Avoid inspecting every row of the ordinary constant-false marker.
	if marker.IsConst() {
		if marker.IsConstNull() {
			return nil, moerr.NewInvalidInputNoCtx("dynamic grouping aggregate marker cannot be NULL")
		}
		if !vector.GetFixedAtNoTypeCheck[bool](marker, 0) {
			return groups, nil
		}
		for i := range groups {
			scratch[i] = aggexec.GroupNotMatched
		}
		return scratch[:len(groups)], nil
	}

	// Validate the entire selected window before changing scratch. NULLs outside
	// this mini-batch are checked when their own window is consumed.
	if nulls := marker.GetNulls(); nulls.Any() {
		for i := range groups {
			if nulls.Contains(uint64(offset + i)) {
				return nil, moerr.NewInvalidInputNoCtx("dynamic grouping aggregate marker cannot be NULL")
			}
		}
	}
	markers := vector.MustFixedColNoTypeCheck[bool](marker)[offset : offset+len(groups)]
	firstSynthetic := 0
	for firstSynthetic < len(markers) && !markers[firstSynthetic] {
		firstSynthetic++
	}
	if firstSynthetic == len(markers) {
		return groups, nil
	}
	copy(scratch, groups)
	for i := firstSynthetic; i < len(markers); i++ {
		if markers[i] {
			scratch[i] = aggexec.GroupNotMatched
		}
	}
	return scratch[:len(groups)], nil
}

// evaluateBuildInput evaluates bat for buildOneBatch, which fills
// aggregates with batchFillAgg.
func (group *Group) evaluateBuildInput(
	proc *process.Process,
	bat *batch.Batch,
) error {
	return group.evaluateGroupByAndAggArgs(proc, bat, true)
}

func (group *Group) retryBuildBatchAfterCapacity(
	proc *process.Process,
	cause error,
) (bool, error) {
	if group == nil || group.ctr.allocationAccount == nil ||
		!mpool.IsRetryableAllocationCapacity(cause) {
		return false, cause
	}
	if drained, err := group.ctr.drainExactCountDistinct(
		proc, group.OpAnalyzer); err != nil {
		return false, err
	} else if drained {
		return true, nil
	}
	if group.ctr.mtyp == H0 || group.ctr.hr.IsEmpty() ||
		group.ctr.hr.Hash.GroupCount() == 0 {
		return false, cause
	}
	if !group.ctr.canSpill() {
		return false, cause
	}
	before := group.ctr.hr.Hash.GroupCount()
	bytes, rows, err := group.ctr.spillDataToDiskWithInput(proc, group.OpAnalyzer, nil, true)
	if err != nil {
		return false, err
	}
	if rows <= 0 || uint64(rows) < before {
		return false, moerr.NewInternalErrorNoCtx(
			"group capacity recovery made no measurable spill progress")
	}
	group.OpAnalyzer.Spill(bytes)
	group.OpAnalyzer.SpillRows(rows)
	group.ctr.aggList, err = group.ctr.makeAggList(group.ctr.aggExprs)
	if err != nil {
		return false, err
	}
	return true, nil
}

func observeHashGrowth(stats *process.OperatorStats, prefix string, before, after int64) {
	if stats == nil || after <= before {
		return
	}
	stats.AddExtraStat(prefix+"GrowthBatches", 1)
	stats.AddExtraStat(prefix+"GrowthBytes", after-before)
	stats.SetMaxExtraStat(prefix+"MaxBytes", after)
}

// Only input builds can spill a resident prefix and retry the unpublished
// chunk. Reload has a separate repartition policy and must make progress.
func (ctr *container) buildInputHashTable(ctx context.Context, analyzer process.Analyzer) error {
	if err := ctr.buildHashTable(ctx, 0); err != nil {
		return err
	}
	if !ctr.autoSpill || ctr.allocationAccount == nil {
		return nil
	}
	h, ok := ctr.hr.Hash.(interface {
		SetResizeAdmission(hashtable.ResizeAdmission)
	})
	if !ok {
		return nil
	}
	h.SetResizeAdmission(func(plan hashtable.ResizePlan) (hashtable.ResizeReservation, error) {
		// The old cells are already in memUsed. A replacement needs the
		// entire new table alongside them; segmented growth only appends.
		// Refresh the share on actual resizes, not on each input chunk.
		if !ctr.canSpill() {
			return nil, nil
		}
		spill, err := ctr.needAdaptiveSpillForGrowth(analyzer, plan.AdditionalBytes)
		if spill {
			return nil, mpool.ErrAllocationAccountCapacity
		}
		return nil, err
	})
	return nil
}

func (ctr *container) buildHashTable(ctx context.Context, preAllocated uint64) error {
	// NOT NULL integer keys are indexed directly while they stay clustered. A
	// presized table (spill reload) already knows its size and gets
	// hash-partitioned keys, so it starts as a hash table.
	directIndex := ctr.mtyp == H8 && !ctr.keyNullable && preAllocated == 0
	if preAllocated < aggHtPreAllocSize {
		preAllocated = aggHtPreAllocSize
	}
	// build hash table
	if err := ctr.hr.BuildHashTable(
		ctx, ctr.mp,
		false,
		ctr.mtyp == HStr && !ctr.nullableCells,
		ctr.keyNullable,
		preAllocated,
		directIndex,
		ctr.hashAllocation,
		ctr.hashIterator,
	); err != nil {
		return err
	}

	// pre-allocate groups for each agg.
	for _, ag := range ctr.aggList {
		if err := ag.PreAllocateGroups(aggHtPreAllocSize); err != nil {
			return err
		}
	}
	return nil
}

func (ctr *container) preflightBuildChunk(
	vs []*vector.Vector,
	offset int,
	rows int,
	insertList []uint8,
	more int,
) error {
	if offset < 0 || rows < 0 || len(insertList) < rows ||
		more < 0 || more > rows {
		return mpool.ErrAllocationAccountInvalid
	}
	if rows == 0 {
		return nil
	}
	selected := 0
	for _, flag := range insertList[:rows] {
		selected += int(flag)
	}
	if selected != more {
		return mpool.ErrAllocationAccountInvariant
	}
	if more == 0 {
		return nil
	}
	if ctr.hr.Hash == nil {
		return mpool.ErrAllocationAccountInvariant
	}
	if len(ctr.groupByBatches) == 0 {
		groupByBatch, err := ctr.createNewGroupByBatch(vs, aggBatchSize)
		if err != nil {
			return err
		}
		ctr.groupByBatches = append(ctr.groupByBatches, groupByBatch)
	}
	current := ctr.groupByBatches[len(ctr.groupByBatches)-1]
	space := aggBatchSize - current.RowCount()
	if more > space && ctr.groupByStandby == nil {
		var err error
		ctr.groupByStandby, err = ctr.createNewGroupByBatch(vs, aggBatchSize)
		if err != nil {
			return err
		}
	}
	preAllocateVectors := func(
		slot *groupByPreflight,
		target *batch.Batch,
		targetRows int,
		flags []uint8,
	) error {
		slot.reset(target)
		for i, destination := range target.Vecs {
			if i >= len(vs) || vs[i] == nil {
				return mpool.ErrAllocationAccountInvariant
			}
			preflight, err := destination.PreExtendSelectedBatchValidated(
				vs[i], offset, rows, flags, targetRows, ctr.groupByMP(),
			)
			if err != nil {
				return err
			}
			slot.vecs[i] = preflight
		}
		return nil
	}
	currentSlot, standbySlot := &ctr.groupByPreflights[0], &ctr.groupByPreflights[1]
	var currentFlags, standbyFlags [hashmap.UnitLimit]uint8
	currentRows, standbyRows := 0, 0
	for row, flag := range insertList[:rows] {
		if flag == 0 {
			continue
		}
		if currentRows < space {
			currentFlags[row] = 1
			currentRows++
		} else {
			standbyFlags[row] = 1
			standbyRows++
		}
	}
	if currentRows > 0 {
		if err := preAllocateVectors(
			currentSlot,
			current,
			current.RowCount()+currentRows,
			currentFlags[:rows],
		); err != nil {
			ctr.cancelGroupByPreflights()
			return err
		}
	} else {
		currentSlot.reset(nil)
	}
	if standbyRows == 0 && ctr.groupByStandby != nil {
		standbySlot.reset(nil)
	}
	if standbyRows > 0 {
		if ctr.groupByStandby == nil {
			return mpool.ErrAllocationAccountInvariant
		}
		if err := preAllocateVectors(
			standbySlot,
			ctr.groupByStandby,
			standbyRows,
			standbyFlags[:rows],
		); err != nil {
			ctr.cancelGroupByPreflights()
			return err
		}
	}
	for _, agg := range ctr.aggList {
		if err := agg.PreAllocateGroups(more); err != nil {
			ctr.cancelGroupByPreflights()
			return err
		}
	}
	return nil
}

// cancelGroupByPreflights drops the selected-batch preflights of an
// unpublished selection. It never releases admitted backing storage; a later
// work unit may reuse that capacity.
func (ctr *container) cancelGroupByPreflights() {
	ctr.clearGroupByPreflights()
}

func (ctr *container) boundedSpillReloadPreAlloc(bucketRows int64) uint64 {
	if bucketRows <= 0 || ctr.spillHashPreAllocSize == 0 {
		return 0
	}
	requested := min(uint64(bucketRows), ctr.spillHashPreAllocSize)
	// Values below 10K are the test-only group-count spill mode, not bytes.
	if ctr.spillMem < 10000 {
		return requested
	}

	used := ctr.memUsed()
	if used >= ctr.spillMem {
		return 0
	}
	available := uint64(ctr.spillMem - used)
	estimate := hashtable.EstimateInt64HashMapSize
	initial := hashtable.Int64HashMapInitialAllocationBytes()
	if ctr.mtyp == HStr && !ctr.nullableCells {
		estimate = hashtable.EstimateStringHashMapSize
		initial = hashtable.StringHashMapInitialAllocationBytes()
	}
	required := func(cardinality uint64) uint64 {
		target := estimate(cardinality)
		if target > ^uint64(0)-initial {
			return ^uint64(0)
		}
		// PreAlloc builds the target cells before releasing the map's initial
		// cells, so the transient peak contains both allocations.
		return initial + target
	}
	if required(requested) <= available {
		return requested
	}

	// Find the largest cardinality whose hash-cell allocation fits below the
	// current spill threshold. buildHashTable still applies the historical 1024
	// minimum, so returning zero never makes the baseline allocation smaller.
	low, high := uint64(0), requested
	for low < high {
		mid := low + (high-low+1)/2
		if required(mid) <= available {
			low = mid
		} else {
			high = mid - 1
		}
	}
	return low
}

func (ctr *container) initGroupKeyTypesFromBatch(vs []*vector.Vector) {
	if len(vs) == 0 {
		return
	}

	if len(ctr.groupByTypes) == 0 {
		ctr.groupByTypes = make([]types.Type, len(vs))
		for i, vec := range vs {
			ctr.groupByTypes[i] = *vec.GetType()
		}
	}
}

func (ctr *container) createNewGroupByBatch(
	vs []*vector.Vector,
	size int,
) (*batch.Batch, error) {
	return ctr.createNewGroupByBatchWithAllocation(
		vs,
		size,
		ctr.groupByMP(),
	)
}

func (ctr *container) createNewGroupByBatchWithAllocation(
	vs []*vector.Vector,
	size int,
	mp *mpool.MPool,
) (*batch.Batch, error) {
	// initialize the groupByTypes.   this is again very bad design.
	// types should be resolved at plan time.
	if len(ctr.groupByTypes) == 0 {
		for _, vec := range vs {
			ctr.groupByTypes = append(ctr.groupByTypes, *vec.GetType())
		}
	}

	b := batch.NewWithSize(len(ctr.groupByTypes))
	for i, typ := range ctr.groupByTypes {
		b.Vecs[i] = vector.NewVec(typ, mp)
	}
	if err := b.PreExtend(mp, size); err != nil {
		ctr.cleanGroupBatch(b)
		return nil, err
	}
	b.SetRowCount(0)
	return b, nil
}

// toIncrease is the exact selection count validated before hash publication.
// Keep that count when splitting a chunk across output batches.
func (ctr *container) appendGroupByBatch(
	vs []*vector.Vector,
	offset int,
	insertList []uint8,
	toIncrease int,
) error {
	if toIncrease == 0 {
		// A duplicate-only chunk must not create a fresh retained batch after
		// the hash preview has committed no new groups.
		return nil
	}

	// first find the target batch.
	if len(ctr.groupByBatches) == 0 ||
		ctr.groupByBatches[len(ctr.groupByBatches)-1].RowCount() >= aggBatchSize {
		groupByBatch := ctr.groupByStandby
		ctr.groupByStandby = nil
		if groupByBatch == nil {
			var err error
			groupByBatch, err = ctr.createNewGroupByBatch(vs, aggBatchSize)
			if err != nil {
				return err
			}
		}
		ctr.groupByBatches = append(ctr.groupByBatches, groupByBatch)
	}
	currBatch := ctr.groupByBatches[len(ctr.groupByBatches)-1]
	spaceLeft := aggBatchSize - currBatch.RowCount()

	thisTime := insertList
	addedRows := toIncrease
	kth := -1
	if toIncrease > spaceLeft {
		kth = findKthNonZero(insertList, spaceLeft)
		thisTime = insertList[:kth+1]
		addedRows = spaceLeft
	}

	// there is enough space in the current batch to insert thisTime.
	preflights := ctr.groupByPreflightsFor(currBatch)
	for i, vec := range currBatch.Vecs {
		var preflight *vector.SelectedBatchPreflight
		if i < len(preflights) {
			preflight = &preflights[i]
		}
		if err := vec.UnionBatchPreflighted(
			vs[i], int64(offset), len(thisTime), thisTime, preflight, ctr.groupByMP()); err != nil {
			return err
		}
	}
	currBatch.AddRowCount(addedRows)

	if toIncrease > spaceLeft {
		// there is not enough space in the current batch to insert thisTime.
		// so we need to append the rest of the insertList to the next batch.
		return ctr.appendGroupByBatch(
			vs, offset+kth+1, insertList[kth+1:], toIncrease-spaceLeft)
	}
	return nil
}

func (group *Group) outputOneBatch(proc *process.Process) (vm.CallResult, error) {
	// Build can switch directly to Eval and publish in the same Call. The
	// Call-entry check therefore does not cover cancellation that arrives while
	// the child batch is being built. Observe it at the output work-unit boundary
	// before advancing result ownership.
	if err, canceled := vm.CancelCheck(proc); canceled {
		return vm.CancelResult, err
	}

	if group.NeedEval {
		return group.ctr.outputOneBatchFinal(proc, group.OpAnalyzer, group.ctr.aggExprs)
	} else {
		// Retire the previous batch only after it has returned to the caller.
		// Generic reload can drain more exact keys, so finish its queue before
		// consuming exact-key leaves. Those leaves remain deferred until EOF.
		if group.ctr.currBatchIdx >= len(group.ctr.groupByBatches) {
			if len(group.ctr.spillBkts) != 0 {
				if _, err := group.ctr.loadSpilledData(proc, group.OpAnalyzer, group.ctr.aggExprs); err != nil {
					return vm.CancelResult, err
				}
			} else if group.ctr.inputDone && group.ctr.distinctSpill != nil {
				loaded, err := group.ctr.loadNextDistinctPartialLeaf(proc)
				if err != nil {
					return vm.CancelResult, err
				}
				if !loaded {
					group.ctr.state = vm.End
					return vm.CancelResult, nil
				}
			}
		}
		// Publish intermediate aggregate state rather than final values.
		res, hasMore, err := group.getNextIntermediateResult(proc)
		if err != nil {
			return vm.CancelResult, err
		}
		if !hasMore {
			if len(group.ctr.spillBkts) != 0 {
				// Keep Eval until all generic spill buckets have been returned.
				// Resetting or ending here would discard every remaining bucket.
				group.ctr.state = vm.Eval
			} else if group.ctr.inputDone {
				if group.ctr.distinctSpill != nil {
					// Keep Eval so the next Call can safely retire this returned
					// batch before loading another exact-key leaf.
					group.ctr.state = vm.Eval
				} else {
					group.ctr.state = vm.End
				}
			} else {
				// switch back to build to receive more data.
				// reset will set state to vm.Build, which will let us
				// process more by Call child.
				group.ctr.state = vm.EvalReset
			}
		}
		return res, nil
	}
}

func (group *Group) getNextIntermediateResult(proc *process.Process) (vm.CallResult, bool, error) {
	// the groupby batches are now in groupbybatches, partial agg result is in agglist.
	// now, we need to stream the partial results in the group by batch as aggs.
	if group.ctr.currBatchIdx >= len(group.ctr.groupByBatches) {
		// done.
		return vm.CancelResult, false, nil
	}
	curr := group.ctr.currBatchIdx
	group.ctr.currBatchIdx += 1
	hasMore := group.ctr.currBatchIdx < len(group.ctr.groupByBatches)

	batch := group.ctr.groupByBatches[curr]

	// The aggregates' states follow the group keys as columns, one row per
	// group (RFC section 2.2). The batch owns them, as it owns the keys.
	mp := group.ctr.groupByMP()
	for _, ag := range group.ctr.aggList {
		first := len(batch.Vecs)
		for _, typ := range ag.PartialTypes() {
			batch.Vecs = append(batch.Vecs, vector.NewVec(typ, mp))
		}
		if err := ag.PartialColumns(curr, batch.Vecs[first:], mp); err != nil {
			return vm.CancelResult, false, err
		}
	}

	res := vm.NewCallResult()
	res.Batch = batch
	return res, hasMore, nil
}

// ReadsWholeInput implements vm.WholeInputReader for these aggregates over all
// rows; without a GROUP BY there is one group, so nothing is spilled or returned
// before the end:
//   - COUNT adds the number of rows, which is the same in any batches.
//   - SUM of DECIMAL up to 38 digits adds integers in a type with at least 22 more digits than the
//     argument, so no partial sum overflows and their order does not matter.
//
// Nothing else is proven. A SUM of floats, for example, first adds up each batch by
// itself, and so depends on the batches.
func (group *Group) ReadsWholeInput(child int) bool {
	if child != 0 || group.SortRollup || group.DynamicGrouping || len(group.GroupBy) != 0 {
		return false
	}
	var all []*plan.Expr // together, as the memory for a batch is that of all
	for i := range group.Aggs {
		agg := &group.Aggs[i]
		args := agg.GetArgExpressions()
		all = append(all, args...)
		if agg.IsDistinct() {
			return false
		}
		switch agg.GetAggID() {
		case aggexec.AggIdOfCountStar, aggexec.AggIdOfCountColumn:
		case aggexec.AggIdOfSum:
			if len(args) != 1 {
				return false
			}
			// typeswitch:partial a DECIMAL256 argument leaves a partial sum fewer spare digits
			switch types.T(args[0].Typ.Id) {
			case types.T_decimal64, types.T_decimal128:
			default:
				return false
			}
		default:
			return false
		}
	}
	return len(group.Aggs) > 0 && colexec.CanRegroupRows(all)
}
