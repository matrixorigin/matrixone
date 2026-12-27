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

package hashjoin

import (
	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// ExtremumProbe is a read-only candidate batch, not a join result. The
// directly consuming Group must finish verifying it before its next call.
type ExtremumProbe struct {
	Input   *batch.Batch
	value   int32
	build   hashmap.Iterator
	matched *bitmap.Bitmap
}

// CallForExtremum can defer verification of new keys to Group's transactional
// preview. An ordinary child call never sees the unverified probe rows.
func (hashJoin *HashJoin) CallForExtremum(proc *process.Process, analyzer process.Analyzer, key, arg *plan.Expr) (vm.CallResult, *ExtremumProbe, error) {
	value, ok := hashJoin.extremumColumn(key, arg)
	if !ok {
		r, err := vm.ChildrenCall(hashJoin, proc, analyzer)
		return r, nil, err
	}
	probe := &ExtremumProbe{value: value}
	hashJoin.extremum = probe
	defer func() { hashJoin.extremum = nil }()
	r, err := vm.ChildrenCall(hashJoin, proc, analyzer)
	if err != nil || r.Status == vm.ExecYield || probe.Input == nil {
		return r, nil, err
	}
	return r, probe, nil
}

// Preview checks only newly proposed groups. A committed group was admitted
// by the same immutable build and its bit was already set. Marks are idempotent
// across capacity retries. Finalize still owns unmatched preserved keys.
func (p *ExtremumProbe) Preview(groups hashmap.TransactionalIterator, start, count int, keys []*vector.Vector, base uint64, plan *hashmap.InsertPlan) (int, error) {
	ids, misses, err := hashmap.PreviewMatchedIntGroups(groups, p.build, start, count, keys, base, plan)
	if err != nil {
		return 0, err
	}
	for _, id := range ids {
		p.matched.Add(id - 1)
	}
	return misses, nil
}

func (hashJoin *HashJoin) extremumColumn(key, arg *plan.Expr) (int32, bool) {
	if !hashJoin.IsRightOuter() || !hashJoin.IsRightJoin || !hashJoin.HashOnPK || hashJoin.NonEqCond != nil || hashJoin.IsShuffle || hashJoin.recursiveProbe ||
		hashJoin.JoinDiagnostic != nil || hashJoin.OwnsConstantFilterDiagnostics || hashJoin.CanSkipProbe ||
		len(hashJoin.ResultCols) != 2 || len(hashJoin.EqConds) != 2 || len(hashJoin.EqConds[0]) != 1 || len(hashJoin.EqConds[1]) != 1 ||
		key.GetCol() == nil || arg.GetCol() == nil || !types.T(key.Typ.Id).IsInteger() {
		return 0, false
	}
	k, v := key.GetCol().ColPos, arg.GetCol().ColPos
	if k < 0 || v < 0 || int(k) >= len(hashJoin.ResultCols) || int(v) >= len(hashJoin.ResultCols) {
		return 0, false
	}
	probe, build := hashJoin.EqConds[0][0], hashJoin.EqConds[1][0]
	value := hashJoin.ResultCols[v]
	return value.Pos, probe.GetCol() != nil && build.GetCol() != nil && probe.Typ.Id == key.Typ.Id && build.Typ.Id == key.Typ.Id &&
		hashJoin.ResultCols[k] == colexec.NewResultPos(1, build.GetCol().ColPos) && value.Rel == 0 && value.Pos >= 0
}

func (hashJoin *HashJoin) offerExtremum(result *vm.CallResult) error {
	ctr, probe := &hashJoin.ctr, hashJoin.extremum
	if ctr.spillEngine != nil || !ctr.probeHashOnPK || !ctr.probeTrackBuildMatches || ctr.rightRowsMatched == nil ||
		ctr.lastIdx != 0 || ctr.probeState != psNextBatch || ctr.checkProbeArea || ctr.checkBuildArea ||
		ctr.leftBat.HasSelection() || int(probe.value) >= len(ctr.leftBat.Vecs) || len(ctr.eqCondVecs) != 1 ||
		!hashmap.SupportsIntKeyLookup(ctr.itr) {
		return nil
	}
	key, value := ctr.eqCondVecs[0], ctr.leftBat.Vecs[probe.value]
	n := ctr.leftBat.RowCount()
	if n <= hashmap.UnitLimit || n > colexec.DefaultBatchSize || n > ctr.maxOutputRows() ||
		key.IsDict() || key.IsConst() || key.HasNull() || value.IsDict() || key.Length() != n || value.Length() != n {
		return nil
	}
	// A selective join should prune before grouping. Use the first lookup
	// only to choose the path. It never proves membership of later rows.
	ids, valid, err := ctr.itr.Find(0, hashmap.UnitLimit, ctr.eqCondVecs)
	if err != nil {
		return err
	}
	hits := 0
	for i, id := range ids {
		if valid[i] != 0 && id != 0 {
			hits++
		}
	}
	// A hit avoids materializing both key and measure. A miss adds one
	// lookup. Stay with the join if the saved copies cannot pay for it.
	if 2*hits <= len(ids)-hits {
		// Continue normal probing with this very lookup.
		ctr.vs, ctr.zvs, ctr.vsIdx = ids, valid, 0
		ctr.uniqueResidual.valid = false
		ctr.probeState = psBatchRow
		return nil
	}
	probe.Input = batch.NewWithSize(2)
	for i, col := range hashJoin.ResultCols {
		if col.Rel == 1 {
			probe.Input.Vecs[i] = key
		} else {
			probe.Input.Vecs[i] = value
		}
	}
	probe.Input.SetRowCount(n)
	probe.build, probe.matched = ctr.itr, ctr.rightRowsMatched
	ctr.leftBat = nil
	result.Batch = ctr.resBat
	return nil
}
