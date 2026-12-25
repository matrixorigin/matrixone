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
	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// residualMarks checks the residual (non-equi) condition of a RIGHT SEMI or
// RIGHT ANTI join over many (probe row, build row) pairs at once.
//
// These joins emit nothing while probing: a pair whose residual holds only
// marks its build row, and the build rows are emitted (matched or not) after
// the probe. So the pairs of a whole probe chunk can be collected, the columns
// the residual reads gathered into two flat batches, and the residual
// evaluated once per batch instead of once per pair. A build row that is
// already marked needs no more checks.
type residualMarks struct {
	leftRows []int64
	sels     []int32
	bats     [2]*batch.Batch
	// cols[0] / cols[1]: the probe / build columns the residual reads.
	cols [2][]int32
}

// usesResidualMarks reports whether the probe checks the residual in batches.
func (hashJoin *HashJoin) usesResidualMarks() bool {
	return hashJoin.NonEqCond != nil &&
		(hashJoin.IsRightSemi() || hashJoin.IsRightAnti()) &&
		!hashJoin.IsAsof()
}

// markResidualMatches handles the rest of the current hash chunk
// (ctr.vs[ctr.vsIdx:]) and marks every build row with a pair whose residual
// holds.
func (ctr *container) markResidualMatches(hashJoin *HashJoin, proc *process.Process) error {
	r := &ctr.residual
	r.leftRows, r.sels = r.leftRows[:0], r.sels[:0]
	row := int64(ctr.lastIdx)
	for k := ctr.vsIdx; k < len(ctr.vs); k, row = k+1, row+1 {
		z, v := ctr.zvs[k], ctr.vs[k]
		if z == 0 || v == 0 {
			continue
		}
		idx := v - 1
		if ctr.probeHashOnPK {
			if !ctr.rightRowsMatched.Contains(idx) {
				r.leftRows = append(r.leftRows, row)
				r.sels = append(r.sels, int32(idx))
			}
		} else {
			for _, sel := range ctr.mp.GetSels(idx) {
				if ctr.rightRowsMatched.Contains(uint64(sel)) {
					continue
				}
				r.leftRows = append(r.leftRows, row)
				r.sels = append(r.sels, sel)
				if len(r.sels) == colexec.DefaultBatchSize {
					if err := ctr.flushResidualPairs(hashJoin, proc); err != nil {
						return err
					}
				}
			}
		}
		if len(r.sels) >= colexec.DefaultBatchSize {
			if err := ctr.flushResidualPairs(hashJoin, proc); err != nil {
				return err
			}
		}
	}
	if err := ctr.flushResidualPairs(hashJoin, proc); err != nil {
		return err
	}
	ctr.lastIdx += len(ctr.vs) - ctr.vsIdx
	ctr.vsIdx = len(ctr.vs)
	return nil
}

// flushResidualPairs evaluates the residual over the collected pairs and
// marks the build rows of those for which it is true (not false, not NULL).
func (ctr *container) flushResidualPairs(hashJoin *HashJoin, proc *process.Process) error {
	r := &ctr.residual
	n := len(r.sels)
	if n == 0 {
		return nil
	}
	vec, err := ctr.evalResidualPairs(hashJoin, proc)
	if err != nil {
		return err
	}
	// Mark through a fixed stack array, one AddMany per full array.
	var marks [hashmap.UnitLimit]uint64
	m := 0
	if vec.IsConst() {
		if vec.IsConstNull() || !vector.MustFixedColWithTypeCheck[bool](vec)[0] {
			n = 0
		}
		for _, sel := range r.sels[:n] {
			marks[m] = uint64(sel)
			if m++; m == len(marks) {
				ctr.rightRowsMatched.AddMany(marks[:])
				m = 0
			}
		}
	} else {
		vals := vector.MustFixedColWithTypeCheck[bool](vec)
		nulls := vec.GetNulls()
		hasNull := !nulls.IsEmpty()
		for i, sel := range r.sels {
			if !vals[i] || hasNull && nulls.Contains(uint64(i)) {
				continue
			}
			marks[m] = uint64(sel)
			if m++; m == len(marks) {
				ctr.rightRowsMatched.AddMany(marks[:])
				m = 0
			}
		}
	}
	ctr.rightRowsMatched.AddMany(marks[:m])
	r.leftRows, r.sels = r.leftRows[:0], r.sels[:0]
	return nil
}

// evalResidualPairs gathers the columns the residual reads for the collected
// (probe row, build row) pairs into two flat batches and evaluates the
// residual over them once. The result belongs to the executor and is valid
// until its next evaluation.
func (ctr *container) evalResidualPairs(hashJoin *HashJoin, proc *process.Process) (*vector.Vector, error) {
	r := &ctr.residual
	n := len(r.sels)
	if r.bats[0] == nil {
		r.bats[0] = newResidualBatch(ctr.leftBat, proc.Mp())
		r.bats[1] = newResidualBatch(ctr.rightBats[0], proc.Mp())
		r.cols[0], r.cols[1] = residualColumns(hashJoin.NonEqCond, len(r.bats[0].Vecs), len(r.bats[1].Vecs))
	}
	mp := proc.Mp()
	for _, c := range r.cols[0] {
		vec := r.bats[0].Vecs[c]
		vec.CleanOnlyData()
		if err := vec.Union(ctr.leftBat.Vecs[c], r.leftRows, mp); err != nil {
			return nil, err
		}
	}
	for _, c := range r.cols[1] {
		vec := r.bats[1].Vecs[c]
		vec.CleanOnlyData()
		if err := ctr.appendBuildColumn(vec, c, r.sels, mp); err != nil {
			return nil, err
		}
	}
	r.bats[0].SetRowCount(n)
	r.bats[1].SetRowCount(n)
	return ctr.nonEqCondExec.Eval(proc, r.bats[:], nil)
}

// uniqueResiduals holds the residual of every matched pair of one hash chunk
// when the build key is unique: each probe row of the chunk has at most one
// build row, so the residual of the whole chunk is one evaluation over at most
// hashmap.UnitLimit pairs instead of one evaluation per pair. The probe loop
// still visits the rows in order and reads the result of its row.
type uniqueResiduals struct {
	// valid: holds[k] is the residual of chunk entry k of ctr.vs.
	valid   bool
	holds   [hashmap.UnitLimit]bool
	entries [hashmap.UnitLimit]int
}

// uniqueResidualHolds returns the residual of chunk entry k, a matched entry
// whose probe row is row. The first call of a chunk evaluates the residual for
// entry k and every matched entry after it.
func (ctr *container) uniqueResidualHolds(hashJoin *HashJoin, proc *process.Process, k int, row int64) (bool, error) {
	u := &ctr.uniqueResidual
	if u.valid {
		return u.holds[k], nil
	}
	r := &ctr.residual
	r.leftRows, r.sels = r.leftRows[:0], r.sels[:0]
	entries := u.entries[:0]
	for i := k; i < len(ctr.vs); i++ {
		u.holds[i] = false
		if ctr.zvs[i] == 0 || ctr.vs[i] == 0 {
			continue
		}
		entries = append(entries, i)
		r.leftRows = append(r.leftRows, row+int64(i-k))
		r.sels = append(r.sels, int32(ctr.vs[i]-1))
	}
	vec, err := ctr.evalResidualPairs(hashJoin, proc)
	r.leftRows, r.sels = r.leftRows[:0], r.sels[:0]
	if err != nil {
		return false, err
	}
	if vec.IsConst() {
		holds := !vec.IsConstNull() && vector.MustFixedColWithTypeCheck[bool](vec)[0]
		for _, i := range entries {
			u.holds[i] = holds
		}
	} else {
		vals := vector.MustFixedColWithTypeCheck[bool](vec)
		nulls := vec.GetNulls()
		hasNull := !nulls.IsEmpty()
		for j, i := range entries {
			u.holds[i] = vals[j] && !(hasNull && nulls.Contains(uint64(j)))
		}
	}
	u.valid = true
	return u.holds[k], nil
}

// newResidualBatch makes an empty batch with src's column types.
func newResidualBatch(src *batch.Batch, mp *mpool.MPool) *batch.Batch {
	bat := batch.NewWithSize(len(src.Vecs))
	for i, vec := range src.Vecs {
		bat.Vecs[i] = vector.NewVec(*vec.GetType(), mp)
	}
	return bat
}

// residualColumns lists the probe (RelPos 0) and build (RelPos 1) columns
// expr reads. For an expression it cannot walk, it lists every column.
func residualColumns(expr *plan.Expr, nLeft, nRight int) (left, right []int32) {
	used := [2][]bool{make([]bool, nLeft), make([]bool, nRight)}
	if !markResidualColumns(expr, used) {
		for i := range used {
			for j := range used[i] {
				used[i][j] = true
			}
		}
	}
	var cols [2][]int32
	for i := range used {
		for j, u := range used[i] {
			if u {
				cols[i] = append(cols[i], int32(j))
			}
		}
	}
	return cols[0], cols[1]
}

func markResidualColumns(expr *plan.Expr, used [2][]bool) bool {
	switch e := expr.Expr.(type) {
	case *plan.Expr_Col:
		rel, pos := e.Col.RelPos, int(e.Col.ColPos)
		if rel < 0 || rel > 1 || pos < 0 || pos >= len(used[rel]) {
			return false
		}
		used[rel][pos] = true
		return true
	case *plan.Expr_F:
		for _, arg := range e.F.Args {
			if !markResidualColumns(arg, used) {
				return false
			}
		}
		return true
	case *plan.Expr_List:
		for _, item := range e.List.List {
			if !markResidualColumns(item, used) {
				return false
			}
		}
		return true
	case *plan.Expr_Lit, *plan.Expr_T, *plan.Expr_Vec, *plan.Expr_P, *plan.Expr_V:
		return true
	default:
		return false
	}
}
