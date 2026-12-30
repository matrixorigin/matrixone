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

package frontend

import (
	"bytes"
	"context"
	"errors"
	"math"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/frontend/databranchutils"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// Fake primary keys identify physical row versions. Equal user-visible bags
// can have different update/delete/insert histories, even over the same LCA.
// Prove equality of signed deltas before feeding those physical histories
// into the conflict matcher. Unequal or unproven cases keep the original
// operation semantics.
func canCompareFakePKDeltas(ctx context.Context, ses *Session, tables tableStuff, dag branchMetaInfo, opt compositeOption, tarProbe, baseProbe types.TS) bool {
	if tables.def.pkKind != fakeKind || !dag.hasLCA() || !tarProbe.EQ(&baseProbe) || tarProbe.IsEmpty() ||
		tables.lcaHasZeroHistory || tables.tarVisibleState || tables.baseVisibleState || tables.tarClearBaseline != nil ||
		tables.boundedPick || opt.preservePickConflicts || opt.acceptPick || !dag.directPickCommit.IsEmpty() || tables.lcaProbeTableId != 0 || tables.lcaRel == nil {
		return false
	}
	if opt.merge && (opt.conflictOpt == nil || opt.conflictOpt.Opt != tree.CONFLICT_ACCEPT) {
		return false
	}
	if len(tables.def.visibleIdxes) == 0 || !slices.Equal(tables.def.commonVisibleIdxes, tables.def.visibleIdxes) ||
		len(tables.def.tarOnlyIdxes) != 0 || len(tables.def.baseColToTarIdx) != len(tables.def.colNames) {
		return false
	}
	for _, idx := range tables.def.baseColToTarIdx {
		if idx < 0 {
			return false
		}
	}
	// Do not infer equal baselines across a physical rebuild or clear, or
	// when the LCA probe requires a substantially different name layout.
	if slices.Contains(dag.pathFromLCAToTarLineageOnly, true) || slices.Contains(dag.pathFromLCAToBaseLineageOnly, true) ||
		slices.Contains(dag.pathFromLCAToTarClearsRows, true) || slices.Contains(dag.pathFromLCAToBaseClearsRows, true) {
		return false
	}
	tarIdent, baseIdent := tables.endpointIdentities(ctx, ses)
	if tarIdent.account != ses.GetAccountId() || tarIdent.account != baseIdent.account || tarIdent.account != tables.resolvedLCAIdentity(ctx, ses).account {
		return false
	}
	tarDef := tables.tarRel.GetTableDef(ctx)
	baseDef := tables.baseRel.GetTableDef(ctx)
	lcaDef := tables.lcaRel.GetTableDef(ctx)
	if tarDef == nil || baseDef == nil || lcaDef == nil {
		return false
	}
	for _, idx := range tables.def.visibleIdxes {
		if idx >= len(tables.def.lcaColNames) || idx >= len(tables.def.baseColNames) ||
			tables.def.colNames[idx] != tables.def.lcaColNames[idx] || tables.def.colNames[idx] != tables.def.baseColNames[idx] {
			return false
		}
		name := tables.def.colNames[idx]
		tarCol, baseCol, lcaCol := dataBranchColumnDefByName(tarDef, name), dataBranchColumnDefByName(baseDef, name), dataBranchColumnDefByName(lcaDef, name)
		if tarCol == nil || baseCol == nil || lcaCol == nil ||
			!isDataBranchLogicalTypeEquivalent(tarCol.Typ, baseCol.Typ) || !isDataBranchLogicalTypeEquivalent(tarCol.Typ, lcaCol.Typ) {
			return false
		}
	}
	return true
}

func equalFakePKDeltas(
	ctx context.Context, ses *Session, bh BackgroundExec, tables tableStuff,
	at types.TS, target, targetTombs, base, baseTombs databranchutils.BranchHashmap,
) (equal bool, err error) {
	// Insert-only comparisons already match visible tuple multiplicities.
	if targetTombs.ItemCount() == 0 && baseTombs.ItemCount() == 0 {
		return false, nil
	}
	// A tombstone can remove at most one old/phantom row. Disjoint bounds
	// on the net row-count changes prove inequality without extra probes.
	if target.ItemCount()-targetTombs.ItemCount() > base.ItemCount() ||
		base.ItemCount()-baseTombs.ItemCount() > target.ItemCount() {
		return false, nil
	}
	options := []databranchutils.BranchHashmapOption{
		databranchutils.WithBranchHashmapAllocator(tables.hashmapAllocator),
		databranchutils.WithBranchHashmapSpillBucketCount(dataBranchMergeSpillBuckets),
	}
	if tables.hashmapAllocator != nil {
		options = append(options, databranchutils.WithBranchHashmapMetadataBudget(tables.hashmapAllocator.throttler))
	}
	left, err := databranchutils.NewBranchHashmap(options...)
	if err != nil {
		return false, err
	}
	defer func() { err = errors.Join(err, left.Close()) }()
	right, err := databranchutils.NewBranchHashmap(options...)
	if err != nil {
		return false, err
	}
	defer func() { err = errors.Join(err, right.Close()) }()
	visible := tables.def.visibleIdxes
	put := func(dst databranchutils.BranchHashmap, bat *batch.Batch) error {
		if bat.RowCount() == 0 {
			return nil
		}
		return databranchutils.PutCountedRows(ctx, dst, bat.Vecs, visible, ses.proc.Mp())
	}
	addSide := func(data, tombs, adds, dels databranchutils.BranchHashmap, name string, side int) (err error) {
		if err = ctx.Err(); err != nil {
			return err
		}
		// The ordinary LCA matcher consumes the live rows. Use a temporary
		// independent projection keyed identically to the source so the
		// actual conflict matcher can still run if equality is disproved.
		live, err := data.Project([]int{tables.def.pkColIdx + 1}, 1)
		if err != nil {
			return err
		}
		defer func() { err = errors.Join(err, live.Close()) }()
		if err = ctx.Err(); err != nil {
			return err
		}
		// Expanded updates give their original and replacement visible rows.
		// Reuse the ordinary LCA lookup and its physical phantom cancellation,
		// rather than duplicating that sensitive reconciliation.
		if err = findDeleteAndUpdateBat(ctx, ses, bh, tables, name, side, func(w batchWithKind) error {
			defer tables.retPool.releaseRetBatch(w.batch, false)
			switch w.kind {
			case diffDelete:
				return put(dels, w.batch)
			case diffInsert:
				return put(adds, w.batch)
			default:
				return moerr.NewInternalErrorNoCtx("unexpected fake primary key delta")
			}
		}, at, true, live, tombs, 1, nil); err != nil {
			return err
		}
		// Remaining live rows are new additions not paired with an LCA row.
		return live.ForEachShardParallel(func(cursor databranchutils.ShardCursor) error {
			bat := tables.retPool.acquireRetBatch(tables, false, ses.proc.Mp())
			defer func() { tables.retPool.releaseRetBatch(bat, false) }()
			flush := func() error {
				if err := put(adds, bat); err != nil {
					return err
				}
				bat.CleanOnlyData()
				return nil
			}
			if err := cursor.ForEach(ctx, func(_, row []byte) error {
				tuple, _, err := live.DecodeRow(row)
				if err != nil {
					return err
				}
				if err = appendTupleToBat(ses, bat, tuple, tables); err != nil {
					return err
				}
				if bat.RowCount() >= maxSqlBatchCnt {
					return flush()
				}
				return ctx.Err()
			}); err != nil {
				return err
			}
			return flush()
		}, 1)
	}
	// (target additions + base deletions) == (base additions + target deletions)
	// iff their visible endpoint multisets over this shared LCA are equal.
	if err = addSide(target, targetTombs, left, right, tables.tarRel.GetTableName(), diffSideTarget); err != nil {
		return false, err
	}
	if err = addSide(base, baseTombs, right, left, tables.baseRel.GetTableName(), diffSideBase); err != nil {
		return false, err
	}
	return equalDataBranchVisibleMultisets(ctx, left, right)
}

// Both scratch stores contain exact encoded tuple keys and partial counts.
// Compare and remove all records for each distinct key as a group. Neither
// repeated duplicate-row probes nor the number of intermediate flushes can
// affect the result. Probe windows are bounded for spilled data.
func equalDataBranchVisibleMultisets(ctx context.Context, left, right databranchutils.BranchHashmap) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	// The comparator uses serial shard iteration. A mismatch is an ordinary
	// negative result, not a comparison error; skip later probes once proven.
	unequal := false
	err := left.ForEachShardParallel(func(cursor databranchutils.ShardCursor) error {
		if unequal {
			return ctx.Err()
		}
		const maxKeys = 1024
		const maxKeyBytes = 1 << 20
		keys := make([][]byte, 0, maxKeys)
		seen := make(map[string]struct{})
		keyBytes := 0
		flush := func() error {
			if unequal || len(keys) == 0 {
				return ctx.Err()
			}
			lcounts := make([]uint64, len(keys))
			rcounts := make([]uint64, len(keys))
			add := func(store databranchutils.BranchHashmap, totals []uint64) func(int, []byte) (bool, error) {
				return func(idx int, row []byte) (bool, error) {
					tuple, _, err := store.DecodeRow(row)
					if err != nil {
						return false, err
					}
					if len(tuple) != 2 {
						return false, moerr.NewInternalErrorNoCtx("unexpected counted visible row")
					}
					count, ok := tuple[1].(uint64)
					if !ok || count == 0 || math.MaxUint64-totals[idx] < count {
						return false, moerr.NewInternalErrorNoCtx("invalid visible row count")
					}
					totals[idx] += count
					return true, nil
				}
			}
			if _, err := cursor.RemoveEncodedKeysMatching(ctx, keys, add(left, lcounts)); err != nil {
				return err
			}
			if _, err := right.RemoveEncodedKeysMatching(ctx, keys, add(right, rcounts)); err != nil {
				return err
			}
			if !slices.Equal(lcounts, rcounts) {
				unequal = true
				return ctx.Err()
			}
			clear(keys)
			keys = keys[:0]
			clear(seen)
			keyBytes = 0
			return nil
		}
		if err := cursor.ForEach(ctx, func(key, _ []byte) error {
			if unequal {
				return ctx.Err()
			}
			if _, ok := seen[string(key)]; ok {
				return ctx.Err()
			}
			// The current row may be removed by flush; keep a detached key.
			k := bytes.Clone(key)
			if len(keys) >= maxKeys || (len(keys) != 0 && keyBytes+len(k) > maxKeyBytes) {
				if err := flush(); err != nil {
					return err
				}
				if unequal {
					return ctx.Err()
				}
			}
			keys = append(keys, k)
			seen[string(k)] = struct{}{}
			keyBytes += len(k)
			return ctx.Err()
		}); err != nil {
			return err
		}
		return flush()
	}, 1)
	if err != nil {
		return false, err
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	return !unequal && left.ItemCount() == 0 && right.ItemCount() == 0, nil
}
