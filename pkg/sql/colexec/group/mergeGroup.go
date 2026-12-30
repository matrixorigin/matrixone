// Copyright 2025 Matrix Origin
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
	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func (mergeGroup *MergeGroup) Prepare(proc *process.Process) error {
	mergeGroup.ctr.state = vm.Build
	if mergeGroup.ctr.mp != nil {
		mergeGroup.ctr.free(proc.Mp())
	}
	mergeGroup.ctr.groupConcatSourceRowsUntrusted = proc != nil &&
		!proc.GroupConcatSourceRowProvenanceTrusted()
	mergeGroup.ctr.aggPlan = aggexec.PlanGroupAggregates(mergeGroup.Aggs, colexec.RepeatableExpression)
	mergeGroup.ctr.aggExprs = mergeGroup.ctr.aggPlan.Run
	mergeGroup.ctr.warningRetentionLimit = process.WarningDiagnosticRetentionLimitForProcess(proc)
	mergeGroup.ctr.warningRetentionSet = true
	mergeGroup.ctr.groupConcatWarnings.SetWarningBudget(
		process.WarningDiagnosticBudgetForProcess(proc))
	mergeGroup.ctr.mp = mpool.MustNewNoLock("merge_group_mpool")
	if mergeGroup.ctr.allocationAccount != nil {
		var err error
		if err = mergeGroup.ctr.mp.BindAllocationAccount(
			mergeGroup.ctr.allocationAccount,
		); err != nil {
			return err
		}
		mergeGroup.ctr.budget, err = proc.GetExecutionResourceBudget()
		if err != nil {
			return err
		}
		if err = mergeGroup.ctr.bindAllocationViews(proc); err != nil {
			return err
		}
		if err = mergeGroup.ctr.installRecoveryCapacity(); err != nil {
			return err
		}
	}
	mergeGroup.ctr.timeZone = proc.Base.SessionInfo.TimeZone
	if err := mergeGroup.ctr.prepareUdas(proc); err != nil {
		return err
	}
	mergeGroup.ctr.groupByTypes = nil
	mergeGroup.ctr.keyNullable = false
	mergeGroup.ctr.keyWidth = 0
	mergeGroup.ctr.mtyp = 0
	mergeGroup.ctr.setGroupByHashKey(mergeGroup.GroupByHashKey)
	mergeGroup.ctr.partialWidth = -1
	if mergeGroup.EmptyGroupingSet || len(mergeGroup.EmptyGroupingSetIDs) > 0 {
		if !mergeGroup.GroupingAware || len(mergeGroup.GroupByTypes) == 0 ||
			(mergeGroup.EmptyGroupingSet && len(mergeGroup.EmptyGroupingSetIDs) > 0) {
			return moerr.NewInternalErrorNoCtx(
				"invalid empty grouping-set merge metadata")
		}
		if len(mergeGroup.EmptyGroupingSetIDs) > 0 &&
			(len(mergeGroup.GroupByTypes) < 2 ||
				mergeGroup.GroupByTypes[len(mergeGroup.GroupByTypes)-1].Oid != types.T_int64) {
			return moerr.NewInternalErrorNoCtx(
				"invalid empty grouping-set merge metadata")
		}
		previous := int64(-1)
		for _, setID := range mergeGroup.EmptyGroupingSetIDs {
			if setID <= previous {
				return moerr.NewInternalErrorNoCtx(
					"empty grouping-set ids must be strictly increasing")
			}
			previous = setID
		}
	}

	if mergeGroup.OpAnalyzer != nil {
		mergeGroup.OpAnalyzer.Reset()
	}
	mergeGroup.OpAnalyzer = process.NewAnalyzer(mergeGroup.GetIdx(), mergeGroup.IsFirst, mergeGroup.IsLast, "merge_group")

	err := mergeGroup.PrepareProjectionWithAllocation(
		proc, mergeGroup.ctr.expressionAllocation)
	if err != nil {
		return err
	}

	mergeGroup.ctr.setSpillMem(mergeGroup.SpillMem, mergeGroup.LocalAutoSpillShares)

	return nil
}

func (mergeGroup *MergeGroup) Call(proc *process.Process) (vm.CallResult, error) {
	if err, isCancel := vm.CancelCheck(proc); isCancel {
		return vm.CancelResult, err
	}

	switch mergeGroup.ctr.state {
	case vm.Build:
		// receive data and merge.
		for !mergeGroup.ctr.inputDone {
			r, err := vm.ChildrenCall(mergeGroup.GetChildren(0), proc, mergeGroup.OpAnalyzer)
			if err != nil {
				return vm.CancelResult, err
			}

			// all handled, going to eval mode.
			//
			// XXX: Note that this test, r.Batch == nil is treated as ExecStop.
			// if r.Status == vm.ExecStop || r.Batch == nil {
			if r.Batch == nil {
				mergeGroup.ctr.state = vm.Eval
				mergeGroup.ctr.inputDone = true
			}

			// empty batch, skip.
			if r.Batch == nil || r.Batch.IsEmpty() {
				continue
			}

			needSpill, err := mergeGroup.buildOneBatch(proc, r.Batch)
			if err != nil {
				return vm.CancelResult, err
			}

			if needSpill {
				if bytes, rows, err := mergeGroup.ctr.spillDataToDisk(proc, mergeGroup.OpAnalyzer, nil); err != nil {
					return vm.CancelResult, err
				} else {
					mergeGroup.OpAnalyzer.Spill(bytes)
					mergeGroup.OpAnalyzer.SpillRows(rows)
				}
			}
		}

		if mergeGroup.ctr.inputDone {
			// EOF and cancellation can arrive in the same child call. Observe
			// cancellation before final merge and spill materialization.
			if err, isCancel := vm.CancelCheck(proc); isCancel {
				return vm.CancelResult, err
			}
			if err := mergeGroup.ensureRuntimeEmptyGroupingSets(); err != nil {
				return vm.CancelResult, err
			}
		}

		// has partial results, merge them.
		// A partial result belongs to an aggregate of the query; the plan
		// says what each aggregate it runs adds for it.
		if mergeGroup.PartialResults != nil {
			partials, err := mergeGroup.ctr.aggPlan.RunPartials(mergeGroup.PartialResults)
			if err != nil {
				return vm.CancelResult, err
			}
			for run, partial := range partials {
				if partial == nil {
					continue
				}
				if run >= len(mergeGroup.ctr.aggList) {
					return vm.CancelResult, moerr.NewInternalErrorNoCtxf(
						"partial result for aggregate %d of %d", run, len(mergeGroup.ctr.aggList))
				}
				if err := mergeGroup.ctr.aggList[run].SeedStatistics(partial); err != nil {
					return vm.CancelResult, err
				}
			}
		}

		if mergeGroup.ctr.isSpilling() {
			if mergeGroup.ctr.distinctSpill != nil {
				if _, err := mergeGroup.ctr.drainExactCountDistinct(
					proc, mergeGroup.OpAnalyzer); err != nil {
					return vm.CancelResult, err
				}
			}
			if bytes, rows, err := mergeGroup.ctr.spillDataToDisk(proc, mergeGroup.OpAnalyzer, nil); err != nil {
				return vm.CancelResult, err
			} else {
				mergeGroup.OpAnalyzer.Spill(bytes)
				mergeGroup.OpAnalyzer.SpillRows(rows)
			}
			if mergeGroup.ctr.distinctSpill != nil && mergeGroup.ctr.mtyp != H0 {
				if err := mergeGroup.ctr.prepareGroupedDistinctContributions(proc); err != nil {
					return vm.CancelResult, err
				}
			}
			if _, err := mergeGroup.ctr.loadSpilledData(proc, mergeGroup.OpAnalyzer, mergeGroup.ctr.aggExprs); err != nil {
				return vm.CancelResult, err
			}
		}
		if mergeGroup.ctr.inputDone {
			if err := mergeGroup.ctr.finalizeExactCountDistinct(
				proc, mergeGroup.OpAnalyzer); err != nil {
				return vm.CancelResult, err
			}
		}

		// output the final result.
		return mergeGroup.ctr.outputOneBatchFinal(proc, mergeGroup.OpAnalyzer, mergeGroup.ctr.aggExprs)

	case vm.Eval:
		return mergeGroup.ctr.outputOneBatchFinal(proc, mergeGroup.OpAnalyzer, mergeGroup.ctr.aggExprs)
	case vm.End:
		return vm.CancelResult, nil
	}
	return vm.CancelResult, moerr.NewInternalError(proc.Ctx, "bug: unknown merge group state")
}

// ensureRuntimeEmptyGroupingSets makes the final merge boundary the owner of
// SQL's empty-input grouping-set semantics. Local Group or projection
// operators normally emit a key-only partial for an all-rolled grouping set,
// but a distributed scan can produce no partial pipeline at all. In that
// topology the final merge must still publish one empty aggregate state for
// every declared empty set.
func (mergeGroup *MergeGroup) ensureRuntimeEmptyGroupingSets() error {
	ctr := &mergeGroup.ctr
	if (!mergeGroup.EmptyGroupingSet && len(mergeGroup.EmptyGroupingSetIDs) == 0) ||
		ctr.mergePartialMetadataSet || len(ctr.groupByBatches) > 0 || ctr.isSpilling() {
		return nil
	}

	ctr.groupByTypes = append(ctr.groupByTypes[:0], mergeGroup.GroupByTypes...)
	setIDs := mergeGroup.EmptyGroupingSetIDs
	rows := len(setIDs)
	if mergeGroup.EmptyGroupingSet {
		setIDs = nil
		rows = 1
	}
	output, err := ctr.newRuntimeEmptyGroupingSetBatch(
		mergeGroup.GroupByTypes, setIDs)
	if err != nil {
		return err
	}

	ctr.mtyp = HStr
	ctr.keyNullable = true
	aggs, err := ctr.makeAggList(mergeGroup.ctr.aggExprs)
	if err != nil {
		ctr.cleanGroupBatch(output)
		return err
	}
	for _, agg := range aggs {
		if err = agg.GroupGrow(rows); err != nil {
			freeAggList(aggs)
			ctr.cleanGroupBatch(output)
			return err
		}
	}
	ctr.aggList = aggs
	ctr.groupByBatches = append(ctr.groupByBatches, output)
	return nil
}

func (mergeGroup *MergeGroup) buildOneBatch(proc *process.Process, bat *batch.Batch) (bool, error) {
	if bat == nil || bat.RowCount() < 0 || bat.RowCount() > aggBatchSize {
		return false, moerr.NewInvalidInputNoCtx(
			"invalid merge-group partial row count")
	}
	for i, vec := range bat.Vecs {
		if vec == nil || vec.Length() != bat.RowCount() {
			return false, moerr.NewInvalidInputNoCtxf(
				"invalid merge-group partial column %d length", i)
		}
	}
	if mergeGroup.ctr.partialWidth < 0 {
		if err := mergeGroup.ctr.measurePartialWidth(mergeGroup.PartialHashMode == H0); err != nil {
			return false, err
		}
	}
	if len(bat.Vecs) < mergeGroup.ctr.partialWidth {
		return false, moerr.NewInvalidInputNoCtx(
			"merge-group partial lacks its aggregate state columns")
	}
	keyCount := len(bat.Vecs) - mergeGroup.ctr.partialWidth
	keys, states := bat.Vecs[:keyCount], bat.Vecs[keyCount:]
	rows := bat.RowCount()
	if err := mergeGroup.ctr.validateGroupByHashKey(len(keys)); err != nil {
		return false, err
	}
	defer mergeGroup.ctr.freeSpillAggList()

	for {
		var err error
		if len(keys) != 0 {
			err = mergeGroup.ctr.ensureRecoveryCapacity(
				bat.RowCount(),
				mergeGroup.OpAnalyzer,
			)
		}
		if err == nil {
			err = mergeGroup.prepareBuildBatch(proc, keys, states, rows)
		}
		if err == nil {
			break
		}
		// A failed decode/preflight can leave recovery-class aggregate staging
		// behind. Return it before spilling the resident prefix so recovery uses
		// the full floor reserved for forward progress.
		mergeGroup.ctr.freeSpillAggList()
		if retried, retryErr := mergeGroup.retryBuildBatchAfterCapacity(proc, err); !retried {
			return false, retryErr
		}
	}
	// One merger consumes all partial groups in this lane.
	if err := mergeGroup.ctr.ensureMemoryGrowthParticipant(1); err != nil {
		return false, err
	}

	// merge intermediate results with only Aggregation.
	if len(keys) == 0 {
		groups := []uint64{1}
		for i, agg := range mergeGroup.ctr.aggList {
			if err := agg.PreflightBatchMerge(
				mergeGroup.ctr.spillAggList[i], 0, groups); err != nil {
				return false, err
			}
		}
		for i, agg := range mergeGroup.ctr.aggList {
			if err := agg.BatchMerge(
				mergeGroup.ctr.spillAggList[i], 0, groups); err != nil {
				return false, err
			}
		}
	} else {
		rowCount := bat.RowCount()
		hashKeyVecs := mergeGroup.ctr.hashKeyVectors(keys)
		for i := 0; i < rowCount; i += hashmap.UnitLimit {
			n := min(rowCount-i, hashmap.UnitLimit)
			var preview groupInsertPreview
			for {
				var err error
				if mergeGroup.ctr.hr.IsEmpty() {
					err = mergeGroup.ctr.buildInputHashTable(proc.Ctx, mergeGroup.OpAnalyzer)
				}
				if err == nil {
					err = mergeGroup.ctr.hr.TxnItr.PreviewInsert(
						i, n, hashKeyVecs,
						mergeGroup.ctr.hr.Hash.GroupCount(),
						&mergeGroup.ctr.hr.insertPlan)
					if err == nil {
						preview.values = mergeGroup.ctr.hr.insertPlan.Values()
						preview.inserted = mergeGroup.ctr.hr.insertPlan.Inserted()
						preview.newGroups = int(mergeGroup.ctr.hr.insertPlan.NewGroups())
					}
					if err == nil && preview.newGroups > 0 {
						var growth uint64
						growth, err = mergeGroup.ctr.recoveryCapacityGrowth(preview.newGroups)
						if err == nil {
							var spill bool
							spill, err = mergeGroup.ctr.needAdaptiveSpillForChunk(
								mergeGroup.OpAnalyzer, growth)
							if err == nil && spill {
								mergeGroup.ctr.freeSpillAggList()
								if retried, retryErr := mergeGroup.retryBuildBatchAfterCapacity(
									proc, mpool.ErrAllocationAccountCapacity); !retried {
									return false, retryErr
								}
								if err = mergeGroup.prepareBuildBatch(proc, keys, states, rows); err != nil {
									return false, err
								}
								continue
							}
						}
					}
					if err == nil &&
						!mergeGroup.ctr.recoveryCapacityCovers(preview.newGroups) {
						err = mergeGroup.ctr.ensureRecoveryCapacity(
							preview.newGroups,
							mergeGroup.OpAnalyzer,
						)
					}
					if err == nil {
						err = mergeGroup.ctr.hr.Hash.PreAlloc(
							mergeGroup.ctr.hr.insertPlan.NewGroups())
					}
					if err == nil {
						err = mergeGroup.ctr.preflightBuildChunk(
							keys, i, n, preview.inserted, preview.newGroups)
					}
					if err == nil {
						for j, agg := range mergeGroup.ctr.aggList {
							if err = agg.PreflightBatchMerge(
								mergeGroup.ctr.spillAggList[j], i,
								preview.values); err != nil {
								break
							}
						}
					}
				}
				if err != nil {
					mergeGroup.ctr.cancelGroupByPreflights()
				}
				if err == nil {
					vals, more, insertErr := mergeGroup.ctr.commitGroupByChunk(
						keys, i, n, preview)
					if insertErr != nil {
						if !isGroupPrePublicationError(insertErr) {
							return false, insertErr
						}
						mergeGroup.ctr.cancelGroupByPreflights()
						err = insertErr
					} else {
						if more > 0 {
							for _, agg := range mergeGroup.ctr.aggList {
								if growErr := agg.GroupGrow(more); growErr != nil {
									return false, growErr
								}
							}
						}
						for j, agg := range mergeGroup.ctr.aggList {
							if err = agg.BatchMerge(
								mergeGroup.ctr.spillAggList[j], i, vals[:n]); err != nil {
								return false, err
							}
						}
						break
					}
				}

				// The decoded partial borrows recovery capacity. Release it before
				// spilling the resident prefix, then decode the immutable input again
				// and resume at the same not-yet-aggregated hash work unit.
				mergeGroup.ctr.freeSpillAggList()
				if retried, retryErr := mergeGroup.retryBuildBatchAfterCapacity(
					proc, err); !retried {
					return false, retryErr
				}
				if err = mergeGroup.prepareBuildBatch(proc, keys, states, rows); err != nil {
					return false, err
				}
			}
		}
	}

	shouldDrain, err := mergeGroup.ctr.shouldDrainExactCountDistinct()
	if err != nil {
		return false, err
	}
	if shouldDrain {
		if _, err := mergeGroup.ctr.drainExactCountDistinct(
			proc, mergeGroup.OpAnalyzer); err != nil {
			return false, err
		}
	}
	needSpill, err := mergeGroup.ctr.shouldSpill(mergeGroup.OpAnalyzer)
	if err != nil {
		return false, err
	}
	if needSpill && mergeGroup.ctr.distinctSpill == nil {
		hasDistinct, err := mergeGroup.ctr.hasExactCountDistinctArguments()
		if err != nil {
			return false, err
		}
		if hasDistinct {
			if _, err := mergeGroup.ctr.drainExactCountDistinct(
				proc, mergeGroup.OpAnalyzer); err != nil {
				return false, err
			}
			needSpill, err = mergeGroup.ctr.shouldSpill(mergeGroup.OpAnalyzer)
			if err != nil {
				return false, err
			}
		}
	}
	return needSpill, nil
}

// prepareBuildBatch loads one immutable partial: the keys, and the aggregate
// states that follow them as columns. The caller subsequently preflights
// exact hash, key, and aggregate capacity before publishing groups, so any
// retryable rejection can replay the partial without duplicate state.
func (mergeGroup *MergeGroup) prepareBuildBatch(
	proc *process.Process,
	keys, states []*vector.Vector,
	rows int,
) error {
	ctr := &mergeGroup.ctr
	ctr.freeSpillAggList()
	mtyp, nullable := mergeGroup.PartialHashMode, mergeGroup.PartialKeyNullable
	if mtyp == H0 && (len(keys) != 0 || rows != 1) {
		return moerr.NewInvalidInputNoCtx(
			"merge-group H0 partial must be one row without group columns")
	}
	if err := validateMergeGroupHashMetadata(
		mtyp, nullable, ctr.hashKeyVectors(keys)); err != nil {
		return err
	}

	// Build the temporary list in the partials' mode before publishing
	// ctr.mtyp; a fresh MergeGroup starts at H0 even when its first partial
	// is grouped.
	var err error
	ctr.spillAggList, err = ctr.makeSpillAggListForMode(
		mergeGroup.ctr.aggExprs, mtyp == H0)
	if err != nil {
		return err
	}
	if len(ctr.aggList) != len(mergeGroup.ctr.aggExprs) {
		ctr.aggList, err = ctr.makeAggListForMode(
			mergeGroup.ctr.aggExprs, ctr.aggregateAllocation, mtyp == H0)
		if err != nil {
			return err
		}
		// Grouped destinations can still enter generic hash spill, whose wire
		// grammar does not include local ordered runs. Configure those only
		// at the terminal reload pass, or here for an incoming H0 partial.
		if mtyp == H0 {
			ctr.configureOrderedAggSpill(proc, mergeGroup.OpAnalyzer, ctr.aggList)
		}
	}
	for _, ag := range ctr.spillAggList {
		width := len(ag.PartialTypes())
		if err := ag.LoadPartial(states[:width], ctr.mp); err != nil {
			return err
		}
		states = states[width:]
	}

	// Publish the mode only after the states have loaded. A rejected partial
	// must not poison the mode used by a retry.
	ctr.mtyp = mtyp
	ctr.keyNullable = nullable
	ctr.mergePartialMetadataSet = true

	if ctr.mtyp == H0 && len(ctr.groupByBatches) == 0 {
		gb, err := ctr.createNewGroupByBatch(keys, 1)
		if err != nil {
			return err
		}
		gb.SetRowCount(1)
		ctr.groupByBatches = append(ctr.groupByBatches, gb)
	}

	if ctr.mtyp == H0 || len(keys) == 0 {
		return nil
	}
	if err := validateMergeGroupColumnTypes(ctr.groupByTypes, keys); err != nil {
		return err
	}
	if ctr.hr.IsEmpty() {
		ctr.initGroupKeyTypesFromBatch(keys)
		if err := ctr.buildInputHashTable(proc.Ctx, mergeGroup.OpAnalyzer); err != nil {
			return err
		}
	}
	return nil
}

// measurePartialWidth counts the state columns that follow the group keys in
// a partial result. MergeGroup measures it when the first partial arrives.
func (ctr *container) measurePartialWidth(singleGroup bool) error {
	aggs, err := ctr.makeSpillAggListForMode(ctr.aggExprs, singleGroup)
	if err != nil {
		return err
	}
	defer freeAggList(aggs)
	ctr.partialWidth = 0
	for _, ag := range aggs {
		ctr.partialWidth += len(ag.PartialTypes())
	}
	return nil
}

// PartialStateTypes returns the aggregate state columns that a keyed partial
// Group writes after its keys for aggs. Group and MergeGroup both execute the
// list PlanGroupAggregates makes of aggs, which can derive AVG from SUM and
// COUNT and share one COUNT, and measurePartialWidth builds that list the same
// way. ok is false when the columns are not known before execution: a
// user-defined aggregate makes its program at run time.
func PartialStateTypes(mp *mpool.MPool, aggs []aggexec.AggFuncExecExpression) (typs []types.Type, ok bool, err error) {
	run := aggexec.PlanGroupAggregates(aggs, colexec.RepeatableExpression).Run
	for _, ag := range run {
		if ag.GetAggID() == aggexec.AggIdOfUda {
			return nil, false, nil
		}
	}
	ctr := container{mp: mp}
	list, err := ctr.makeAggListWithAllocationMode(run, nil, false)
	if err != nil {
		return nil, false, err
	}
	defer freeAggList(list)
	for _, ag := range list {
		typs = append(typs, ag.PartialTypes()...)
	}
	return typs, true, nil
}

// validateMergeGroupHashMetadata keeps the serialized hash mode honest before
// an IntHashMap sees the partial. Its key encoder uses fixed eight-byte slots
// and trusts both the global NULL marker mode and the combined physical width.
func validateMergeGroupHashMetadata(
	mtyp int32,
	nullable bool,
	vectors []*vector.Vector,
) error {
	keyWidth := 0
	for i, vec := range vectors {
		if vec == nil {
			return moerr.NewInvalidInputNoCtxf(
				"nil merge-group hash key column %d", i)
		}
		if !nullable && mergeGroupHashKeyHasNull(vec) {
			return moerr.NewInvalidInputNoCtxf(
				"merge-group hash metadata marks keys non-nullable but hash key column %d contains null", i)
		}
		if mtyp != H8 {
			continue
		}
		typ := vec.GetType()
		width := GetKeyWidth(typ.Oid, typ.Width, nullable)
		if width < 0 || width > 8-keyWidth {
			return moerr.NewInvalidInputNoCtx(
				"merge-group H8 hash key width exceeds 8 bytes")
		}
		keyWidth += width
	}
	return nil
}

func mergeGroupHashKeyHasNull(vec *vector.Vector) bool {
	if vec.IsConstNull() {
		return vec.Length() > 0
	}
	return vec.GetNulls().GetBitmap().CountRange(0, uint64(vec.Length())) > 0
}

func validateMergeGroupColumnTypes(
	expected []types.Type,
	vectors []*vector.Vector,
) error {
	for i, vec := range vectors {
		if vec == nil {
			return moerr.NewInvalidInputNoCtxf(
				"nil merge-group column %d", i)
		}
	}
	if len(expected) == 0 {
		return nil
	}
	if len(expected) != len(vectors) {
		return moerr.NewInvalidInputNoCtx(
			"inconsistent merge-group column count")
	}
	for i, vec := range vectors {
		incoming := *vec.GetType()
		want := expected[i]
		incoming.SetNotNull(false)
		want.SetNotNull(false)
		if incoming != want {
			return moerr.NewInvalidInputNoCtxf(
				"inconsistent merge-group column type at %d", i)
		}
	}
	return nil
}

func (mergeGroup *MergeGroup) retryBuildBatchAfterCapacity(
	proc *process.Process,
	cause error,
) (bool, error) {
	if mergeGroup == nil || mergeGroup.ctr.allocationAccount == nil ||
		!mpool.IsRetryableAllocationCapacity(cause) {
		return false, cause
	}
	if drained, err := mergeGroup.ctr.drainExactCountDistinct(
		proc, mergeGroup.OpAnalyzer); err != nil {
		return false, err
	} else if drained {
		return true, nil
	}
	if mergeGroup.ctr.mtyp == H0 || mergeGroup.ctr.hr.IsEmpty() ||
		mergeGroup.ctr.hr.Hash.GroupCount() == 0 {
		return false, cause
	}
	if !mergeGroup.ctr.canSpill() {
		return false, cause
	}
	before := mergeGroup.ctr.hr.Hash.GroupCount()
	bytes, rows, err := mergeGroup.ctr.spillDataToDisk(
		proc,
		mergeGroup.OpAnalyzer,
		nil,
	)
	if err != nil {
		return false, err
	}
	if rows <= 0 || uint64(rows) < before {
		return false, moerr.NewInternalErrorNoCtx(
			"merge group capacity recovery made no measurable spill progress")
	}
	mergeGroup.OpAnalyzer.Spill(bytes)
	mergeGroup.OpAnalyzer.SpillRows(rows)
	return true, nil
}
