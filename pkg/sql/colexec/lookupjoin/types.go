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

// Package lookupjoin joins the rounds of a recursive CTE with a table on the
// table's leading key column. A plain hash join builds its table on the whole
// scan before the first round; here each round reads only the rows its keys
// select, until the lookups have read as much as one full scan.
package lookupjoin

import (
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/cteaccount"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashjoin"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/table_scan"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

var _ vm.Operator = new(LookupJoin)
var _ vm.Operator = new(roundInput)

const opName = "lookup_join"

// maxLookupRounds bounds the rounds that look keys up. Opening a reader takes
// about a millisecond, which a long chain of small rounds would add up. It also
// keeps the join map tags apart: every round publishes its join map under
// its own message tag, JoinMapTag + round<<16.
const maxLookupRounds = 1 << 10

// The whole table is read and hashed, once, before the lookups cost as much.
// Hashing takes several times as long as reading, so the lookups may read the
// table's blocks lookupScans times but hash only 1/hashedFraction of its rows.
const (
	lookupScans    = 4
	hashedFraction = 8
)

// OpenScan sets scan's reader and key filter for one round and returns the
// number of blocks the reader can read. A nil key opens the whole table.
type OpenScan func(proc *process.Process, scan *table_scan.TableScan, key *plan.Expr) (blocks int, err error)

type container struct {
	// opened tells that build and join hold a round's state.
	opened bool
	// full tells that the join holds the whole table, for all later rounds.
	full bool
	// finalLookup marks the one filtered scan that replaced a full build.
	finalLookup bool
	rounds      int32
	// blocks is the number of blocks the lookups could have read so far.
	blocks int
	// lookedUp is the number of keys looked up so far.
	lookedUp int
	keyExec  colexec.ExpressionExecutor
	keys     *vector.Vector
}

// LookupJoin owns an ordinary hash join and its hash build and runs both once
// per round. Its children are the join, over a roundInput, and the build, over
// the table scan.
type LookupJoin struct {
	vm.OperatorBase
	ctr container

	// ProbeKey is the key over the recursive side's batches.
	ProbeKey *plan.Expr
	// TableKey is the key column of the scan.
	TableKey *plan.Expr
	// TableBlocks and TableRows are the estimated size of the table.
	TableBlocks, TableRows int
	// LastRound and RowsPerKey are cost estimates for a bounded recursion.
	// Zero means unknown. Neither determines when the recursion ends.
	LastRound  int64
	RowsPerKey float64
	Open       OpenScan
	// ReleaseScan releases what Open needs, once, together with the operator.
	ReleaseScan func()

	input      *roundInput
	join       *hashjoin.HashJoin
	build      *hashbuild.HashBuild
	scan       *table_scan.TableScan
	joinMapTag int32
}

// New assembles the operator. The caller sets the analysis fields of join,
// build and scan.
func New(probe vm.Operator, join *hashjoin.HashJoin, build *hashbuild.HashBuild, scan *table_scan.TableScan) *LookupJoin {
	input := &roundInput{}
	input.AppendChild(probe)
	join.AppendChild(input)
	build.AppendChild(scan)
	op := &LookupJoin{input: input, join: join, build: build, scan: scan, joinMapTag: join.JoinMapTag}
	op.AppendChild(join)
	op.AppendChild(build)
	return op
}

// SetAnalyzeControl also covers the internal input.
func (op *LookupJoin) SetAnalyzeControl(nodeIdx int, isFirst bool) {
	op.OperatorBase.SetAnalyzeControl(nodeIdx, isFirst)
	op.input.SetAnalyzeControl(nodeIdx, false)
}

func (op *LookupJoin) GetOperatorBase() *vm.OperatorBase { return &op.OperatorBase }

func (op *LookupJoin) OpType() vm.OpType { return vm.LookupJoin }

func (op *LookupJoin) ExecProjection(_ *process.Process, input *batch.Batch) (*batch.Batch, error) {
	return input, nil
}

func (op *LookupJoin) Reset(proc *process.Process, _ bool, _ error) { op.clean(proc) }

func (op *LookupJoin) Free(proc *process.Process, _ bool, _ error) { op.clean(proc) }

func (op *LookupJoin) Release() {
	if op.ReleaseScan != nil {
		op.ReleaseScan()
		op.ReleaseScan = nil
	}
}

func (op *LookupJoin) clean(proc *process.Process) {
	op.freeKeys(proc)
	op.ctr = container{}
	op.setJoinMapTag(op.joinMapTag)
}

func (op *LookupJoin) freeKeys(proc *process.Process) {
	if op.ctr.keyExec != nil {
		op.ctr.keyExec.Free()
	}
	if op.ctr.keys != nil {
		op.ctr.keys.Free(proc.Mp())
	}
	op.ctr.keyExec, op.ctr.keys = nil, nil
}

func (op *LookupJoin) setJoinMapTag(tag int32) {
	op.join.JoinMapTag, op.build.JoinMapTag = tag, tag
}

// roundInput gives the join one round at a time: it keeps a round's batches
// while the round's keys are looked up. Once the join holds the whole table it
// passes its child through.
type roundInput struct {
	vm.OperatorBase

	memory cteaccount.Accountant
	cached []*batch.Batch // slots reused by every round
	count  int            // batches of the current round in cached
	next   int
	rows   int
	// marker is the child's end-of-round batch, nil at the end of the input.
	marker *batch.Batch
	ended  bool
	pass   bool
}

func (in *roundInput) GetOperatorBase() *vm.OperatorBase { return &in.OperatorBase }

func (in *roundInput) OpType() vm.OpType { return vm.LookupJoin }

func (in *roundInput) ExecProjection(_ *process.Process, input *batch.Batch) (*batch.Batch, error) {
	return input, nil
}

func (in *roundInput) Reset(proc *process.Process, _ bool, _ error) { in.clean(proc) }

func (in *roundInput) Free(proc *process.Process, _ bool, _ error) { in.clean(proc) }

func (in *roundInput) Release() {}

func (in *roundInput) clean(proc *process.Process) {
	in.releaseCache(proc)
	in.marker = nil
	in.count, in.next, in.rows, in.ended, in.pass = 0, 0, 0, false, false
}

// releaseCache frees the batches of the current round and their charge.
func (in *roundInput) releaseCache(proc *process.Process) {
	for _, bat := range in.cached {
		if bat != nil {
			bat.Clean(proc.Mp())
		}
	}
	in.cached = nil
	in.memory.Release()
}
