// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package lookupjoin

import (
	"bytes"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func (op *LookupJoin) String(buf *bytes.Buffer) {
	buf.WriteString(opName)
	buf.WriteString(": lookup join ")
}

func (op *LookupJoin) Prepare(proc *process.Process) error {
	if op.OpAnalyzer == nil {
		op.OpAnalyzer = process.NewAnalyzer(op.GetIdx(), op.IsFirst, op.IsLast, opName)
	} else {
		op.OpAnalyzer.Reset()
	}
	if op.ctr.keyExec != nil {
		return nil
	}
	var err error
	op.ctr.keyExec, err = colexec.NewExpressionExecutor(proc, op.ProbeKey)
	return err
}

func (op *LookupJoin) Call(proc *process.Process) (vm.CallResult, error) {
	// A non-leading lookup borrows just one probe batch. Finishing its
	// hash table does not end the recursive round. Only the child's
	// actual marker, or the end of its stream, may do that.
	for {
		result, err := op.callRound(proc)
		if err != nil || !op.NonLeading || op.ctr.full || result.Batch != nil || op.input.rows == 0 {
			return result, err
		}
	}
}

func (op *LookupJoin) callRound(proc *process.Process) (vm.CallResult, error) {
	if !op.ctr.opened {
		if matches, err := op.startRound(proc); err != nil {
			return vm.CancelResult, err
		} else if !matches {
			return op.endRound(), nil
		}
	}
	result, err := vm.ChildrenCall(op.join, proc, op.OpAnalyzer)
	if err != nil {
		return result, err
	}
	if !op.ctr.full && (result.Batch == nil || result.Batch.Last()) {
		op.closeRound(proc)
		if op.ctr.finalLookup {
			// As at the switch to a full build, return the probe buffers
			// before the recursive scan copies the next (often largest)
			// result. Keep the input ready even if the estimate was wrong.
			op.input.releaseCache(proc)
			if err := op.input.memory.Bind(proc, nil); err != nil {
				return vm.CancelResult, err
			}
		}
		return op.endRound(), nil
	}
	return result, nil
}

// startRound collects the next round and builds the hash table it probes. It
// reports false when no row of the round can match.
func (op *LookupJoin) startRound(proc *process.Process) (bool, error) {
	ctr := &op.ctr
	limit := op.TableRows / hashedFraction
	if ctr.finalLookup {
		// Only one extra lookup is allowed. Check for an empty round even
		// if the last scan hit the block cap. Any more input gets the same
		// unfiltered build as it would have had without the hint.
		limit = 1
	} else if ctr.blocks >= lookupScans*op.TableBlocks || ctr.rounds >= maxLookupRounds {
		limit = 0
	}
	op.input.speculative = op.NonLeading
	probeLimit := limit
	if op.NonLeading {
		probeLimit = min(limit, maxUnsortedRows+1)
		if ctr.rounds >= maxUnsortedRounds || ctr.blocks >= op.TableBlocks/unsortedBlockFraction {
			// Still check for the end of recursion before paying for a full build.
			probeLimit = 1
		}
	}
	var err error
	if ctr.full, err = op.input.collect(proc, probeLimit); err != nil {
		return false, err
	}
	var key *plan.Expr
	if !ctr.full {
		if err = op.collectKeys(proc); err != nil {
			return false, err
		}
		count := 0
		if ctr.keys != nil {
			count = ctr.keys.Length()
		}
		if count == 0 {
			return false, nil
		}
		if ctr.full = op.shouldBuildFull(count, limit); !ctr.full {
			if key, err = op.keyFilter(proc); err != nil {
				return false, err
			}
			if ctr.finalLookup {
				// The filter owns a copy. Drop the vector sized for all
				// probes, including duplicates, before building the hash table.
				op.freeKeys(proc)
			}
			ctr.lookedUp += count
		}
	}
	return true, op.openRound(proc, key)
}

// shouldBuildFull normally extrapolates the rows hashed per key so far.
// Stop early enough that later rounds can reuse the full hash table.
func (op *LookupJoin) shouldBuildFull(count, limit int) bool {
	ctr := &op.ctr
	if ctr.lookedUp == 0 {
		return false
	}
	hashed := float64(op.build.OpAnalyzer.GetOpStats().InputRows)
	estimate := hashed * float64(count) / float64(ctr.lookedUp)
	if hashed+estimate < float64(limit) {
		return false
	}

	// A few high-fanout keys can greatly overestimate a larger round.
	// The last round cannot reuse a full build. Try the table average
	// against the same budget, counting all work so far. Only raise the
	// budget to the usual IN limit when the forecast falls by at least
	// half. Leave room for the next (normally empty) round under both caps.
	if int64(ctr.rounds)+1 == op.LastRound && op.RowsPerKey > 0 &&
		count > ctr.lookedUp && count <= plan2.InFilterCardLimitNonPK &&
		hashed < float64(limit) && ctr.rounds+1 < maxLookupRounds && ctr.blocks < (lookupScans-1)*op.TableBlocks {
		planned := op.RowsPerKey * float64(count)
		budget := float64(limit)
		if 2*planned <= estimate {
			budget = float64(op.TableRows) * plan2.InFilterSelectivityLimit
		}
		if hashed+planned < budget {
			ctr.finalLookup = true
			return false
		}
	}
	return true
}

// endRound passes the recursive side's end-of-round batch on, or ends.
func (op *LookupJoin) endRound() vm.CallResult {
	if op.input.pending == nil || !op.input.pending.Last() {
		return vm.CancelResult
	}
	return vm.CallResult{Batch: op.input.pending, Status: vm.ExecNext}
}

// A preceding primary-key lookup has already collected the entire
// frontier. If this join probes on that same equality column, every
// batch it will receive before the marker is covered by those keys.
// Missing vertices only add false positives, checked by the hash join.
func (op *LookupJoin) frontierKeys() *vector.Vector {
	prev, ok := op.input.GetChildren(0).(*LookupJoin)
	col := op.ProbeKey.GetCol()
	if !ok || !prev.PrimaryKey || prev.NonLeading || prev.ctr.full || !prev.ctr.opened ||
		prev.ctr.keys == nil || prev.input.rows > maxUnsortedRows || col == nil ||
		col.ColPos < 0 || int(col.ColPos) >= len(prev.join.ResultCols) ||
		prev.ProbeKey.Typ.Id != op.ProbeKey.Typ.Id || prev.TableKey.Typ.Id != op.ProbeKey.Typ.Id {
		return nil
	}
	out := prev.join.ResultCols[col.ColPos]
	eq := prev.join.EqConds
	if len(eq) != 2 || len(eq[0]) != 1 || len(eq[1]) != 1 || (out.Rel != 0 && out.Rel != 1) {
		return nil
	}
	if key := eq[out.Rel][0].GetCol(); key == nil || key.ColPos != out.Pos {
		return nil
	}
	return prev.ctr.keys
}

// collectKeys puts the distinct keys of this round, sorted, into ctr.keys.
func (op *LookupJoin) collectKeys(proc *process.Process) error {
	if op.ctr.keys != nil {
		op.ctr.keys.CleanOnlyData()
	}
	batches := op.input.cached[:op.input.count]
	if op.NonLeading && op.input.rows > 0 {
		if keys := op.frontierKeys(); keys != nil {
			// Already sorted and distinct. Copy only the keys, never the
			// probe rows. The preceding lookup owns its vector.
			op.input.throughMarker = true
			if op.ctr.keys == nil {
				op.ctr.keys = vector.NewVec(*keys.GetType(), proc.Mp())
			}
			return appendKeys(op.ctr.keys, keys, keys.Length(), proc)
		}
		batches = []*batch.Batch{op.input.pending}
	}
	for _, bat := range batches {
		vec, err := op.ctr.keyExec.Eval(proc, []*batch.Batch{bat}, nil)
		if err != nil {
			return err
		}
		if op.ctr.keys == nil {
			op.ctr.keys = vector.NewVec(*vec.GetType(), proc.Mp())
		}
		if err = appendKeys(op.ctr.keys, vec, bat.RowCount(), proc); err != nil {
			return err
		}
	}
	if op.ctr.keys == nil {
		return nil
	}
	return op.ctr.keys.InplaceSortAndCompact(proc.Mp())
}

// keyFilter returns the filter "table key IN (ctr.keys)".
func (op *LookupJoin) keyFilter(proc *process.Process) (*plan.Expr, error) {
	data, err := op.ctr.keys.MarshalBinary()
	if err != nil {
		return nil, err
	}
	return util.MakeInExpr(proc.Ctx, op.TableKey, int32(op.ctr.keys.Length()), data, op.MatchPrefix), nil
}

func appendKeys(keys, vec *vector.Vector, rows int, proc *process.Process) error {
	if vec.IsConstNull() {
		return nil
	}
	if vec.IsConst() {
		return keys.UnionOne(vec, 0, proc.Mp())
	}
	if !vec.HasNull() {
		return keys.UnionBatch(vec, 0, rows, nil, proc.Mp())
	}
	for i := range rows {
		if vec.IsNull(uint64(i)) {
			continue
		}
		if err := keys.UnionOne(vec, int64(i), proc.Mp()); err != nil {
			return err
		}
	}
	return nil
}

// FullBuildTag keeps the ordinary build separate from all filtered rounds.
func (op *LookupJoin) FullBuildTag() int32 {
	return op.joinMapTag + (maxUnsortedRounds+1)<<16
}

// ScannedBlocks charges repeated reads on every speculative lookup.
func (op *LookupJoin) ScannedBlocks() int { return op.ctr.blocks }

// openRound builds the hash table the round probes, on the rows key selects or
// on the whole table. Only the first round finds the join and the build as
// vm.Prepare left them.
func (op *LookupJoin) openRound(proc *process.Process, key *plan.Expr) error {
	ctr := &op.ctr
	op.setJoinMapTag(op.joinMapTag + ctr.rounds<<16)
	op.scan.Reset(proc, false, nil)
	var blocks int
	var err error
	if key != nil || !op.NonLeading {
		blocks, err = op.Open(proc, op.scan, key)
		if err != nil {
			return err
		}
		if op.NonLeading && !ctr.full && op.scan.Reader == nil {
			// No reader was started. Discard its IN filter.
			op.scan.Reset(proc, false, nil)
			ctr.full = true
		}
	}
	if op.input.pass = ctr.full; ctr.full {
		op.freeKeys(proc)
		if op.NonLeading {
			if op.StartFullBuild == nil {
				return moerr.NewInternalErrorNoCtx("missing recursive full build")
			}
			op.join.JoinMapTag = op.FullBuildTag()
			if ctr.rounds > 0 {
				if err := prepareAgain(op.join, proc); err != nil {
					return err
				}
			}
			ctr.opened = true
			return op.StartFullBuild()
		}
	}
	ctr.blocks += blocks
	if err = prepareAgain(op.scan, proc); err != nil {
		return err
	}
	if ctr.finalLookup && !ctr.full {
		op.scan.AllowLookupFilterRetirement()
	}
	if ctr.rounds > 0 {
		if err = prepareAgain(op.build, proc); err != nil {
			return err
		}
		if err = prepareAgain(op.join, proc); err != nil {
			return err
		}
	}
	vm.ConfigureSelectionEdges(op.build)
	ctr.rounds++
	ctr.opened = true
	op.build.SetFullLookup(ctr.full)
	_, err = vm.ChildrenCall(op.build, proc, op.OpAnalyzer)
	return err
}

func (op *LookupJoin) closeRound(proc *process.Process) {
	op.build.Reset(proc, false, nil)
	op.join.Reset(proc, false, nil)
	op.ctr.opened = false
}

// prepareAgain prepares a child for another round and keeps the statistics it
// has collected, which Prepare starts over.
func prepareAgain(child vm.Operator, proc *process.Process) error {
	base := child.GetOperatorBase()
	analyzer := base.OpAnalyzer
	base.OpAnalyzer = nil
	err := child.Prepare(proc)
	if analyzer != nil {
		base.OpAnalyzer = analyzer
	}
	return err
}

func (in *roundInput) String(buf *bytes.Buffer) {
	buf.WriteString(opName)
	buf.WriteString(": round input ")
}

func (in *roundInput) Prepare(proc *process.Process) error {
	if in.OpAnalyzer == nil {
		in.OpAnalyzer = process.NewAnalyzer(in.GetIdx(), in.IsFirst, in.IsLast, opName)
	} else {
		in.OpAnalyzer.Reset()
	}
	return in.memory.Bind(proc, in.cached)
}

// collect reads the next round: the child's batches up to its end-of-round
// batch. It stops early, and reports true, once the round has limit rows. The
// child may reuse a batch after it returns the next one.
func (in *roundInput) collect(proc *process.Process, limit int) (bool, error) {
	in.count, in.next, in.rows, in.pending = 0, 0, 0, nil
	in.throughMarker = false
	for in.rows < limit {
		result, err := vm.ChildrenCall(in.GetChildren(0), proc, in.OpAnalyzer)
		if err != nil {
			return false, err
		}
		if result.Batch == nil {
			in.ended = true
			return false, nil
		}
		if result.Batch.Last() {
			in.pending = result.Batch
			return false, nil
		}
		if result.Batch.IsEmpty() {
			continue
		}
		if in.speculative {
			// The child owns this batch until the next call. Join it
			// before requesting more, so even a successful speculative
			// lookup cannot take quota from another recursive operator.
			in.pending = result.Batch
			in.rows = result.Batch.RowCount()
			return in.rows >= limit, nil
		}
		if _, err = in.memory.CacheBatch(proc, in.OpAnalyzer, &in.cached, in.count, result.Batch, nil); err != nil {
			return false, err
		}
		in.count++
		in.rows += result.Batch.RowCount()
	}
	return true, nil
}

func (in *roundInput) Call(proc *process.Process) (vm.CallResult, error) {
	if in.next < in.count {
		in.next++
		return vm.CallResult{Batch: in.cached[in.next-1], Status: vm.ExecHasMore}, nil
	}
	if in.pass && in.cached != nil {
		// The join is done with the last cached batch, and no round follows
		// that needs the cache.
		in.releaseCache(proc)
	}
	if pending := in.pending; pending != nil {
		if in.pass || in.speculative {
			in.pending = nil
		}
		return vm.CallResult{Batch: pending, Status: vm.ExecNext}, nil
	}
	if !in.pass && in.throughMarker {
		result, err := vm.ChildrenCall(in.GetChildren(0), proc, in.OpAnalyzer)
		if result.Batch == nil || result.Batch.Last() {
			in.pending, in.rows = result.Batch, 0
		}
		return result, err
	}
	if !in.pass || in.ended {
		return vm.CancelResult, nil
	}
	return vm.ChildrenCall(in.GetChildren(0), proc, in.OpAnalyzer)
}
