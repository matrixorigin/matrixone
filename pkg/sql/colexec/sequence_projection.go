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

package colexec

import (
	"slices"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// SequenceProjection owns the output of expressions that must be evaluated
// together in row order. Ordinary projections need no additional buffers.
type SequenceProjection struct {
	columns []int
	values  []*vector.Vector
}

// A single unconditional NEXTVAL of a literal sequence can supply every
// subsequent matching reader. Collect the whole projection before changing
// any executor: a later write or conditional call can invalidate the binding.
type sequenceBinding struct {
	producer *FunctionExpressionExecutor
	name     string
	readers  []*FunctionExpressionExecutor
	ordered  bool
}

func literalSequenceName(arg ExpressionExecutor) string {
	fixed, ok := arg.(*FixedVectorExpressionExecutor)
	if !ok || !fixed.resultVector.IsConst() || fixed.resultVector.IsConstNull() {
		return ""
	}
	return fixed.resultVector.GetStringAt(0)
}

// collect follows the evaluation order of ordinary function arguments.
// A list or a masked branch need not evaluate one value per input row.
func (b *sequenceBinding) collect(exec ExpressionExecutor) bool {
	fn, ok := exec.(*FunctionExpressionExecutor)
	if !ok {
		if list, ok := exec.(*ListExpressionExecutor); ok && b.collectArgs(list.parameterExecutor) {
			b.ordered = true
			return true
		}
		return false
	}
	used := b.collectArgs(fn.parameterExecutor)
	switch fn.fid {
	case function.NEXTVAL, function.SETVAL:
		b.name = literalSequenceName(fn.parameterExecutor[0])
		if b.producer != nil || fn.fid == function.SETVAL || b.name == "" {
			b.ordered = true
		}
		b.producer = fn
		return true
	case function.CURRVAL, function.LASTVAL:
		if b.producer == nil || (fn.fid == function.CURRVAL && literalSequenceName(fn.parameterExecutor[0]) != b.name) {
			b.ordered = true
		}
		b.readers = append(b.readers, fn)
		return true
	}
	if used && (fn.volatile || fn.timeDependent || fn.fid == function.IFF || fn.fid == function.CASE || fn.fid == function.COALESCE) {
		b.ordered = true
	}
	return used
}

func (b *sequenceBinding) collectArgs(args []ExpressionExecutor) bool {
	used := false
	for _, arg := range args {
		// Visit every argument, including any calls after the first match.
		if b.collect(arg) {
			used = true
		}
	}
	return used
}

// PrepareSequenceProjection keeps independent calls and eager expressions
// vectorized. Only dependent calls that cannot share a producer need a gate
// and row-ordered output buffers.
func PrepareSequenceProjection(execs []ExpressionExecutor) *SequenceProjection {
	var b sequenceBinding
	var cols []int
	for i, exec := range execs {
		if b.collect(exec) {
			cols = append(cols, i)
		}
	}
	if b.producer == nil || len(b.readers) == 0 {
		return nil
	}
	if b.ordered {
		return &SequenceProjection{columns: cols, values: make([]*vector.Vector, len(cols))}
	}
	producer := b.producer
	for _, reader := range b.readers {
		// The binding has the lifetime of the projection. Keep it when a
		// prepared statement resets the per-query function state.
		reader.resetFn = func() error { return nil }
		reader.evalFn = func(_ []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, n int, _ *function.FunctionSelectList) error {
			src := producer.resultVector.GetResultVector()
			return result.GetResultVector().UnionBatch(src, 0, n, nil, proc.Mp())
		}
	}
	return nil
}

// Eval returns vectors borrowed from the expression executors or this
// projection. Both the standalone operator and fused projections use it.
func (p *SequenceProjection) Eval(proc *process.Process, input *batch.Batch, execs []ExpressionExecutor, output *batch.Batch) error {
	batches := []*batch.Batch{input}
	orderedWarnings := false
	if p != nil {
		if warnings := proc.GetWarningDiagnosticBatch(); warnings != nil {
			previousGroup, previousColumn := proc.WarningColumnGroup, proc.WarningColumnOrdinal
			proc.WarningColumnGroup = warnings.NewAssignmentColumnGroup()
			orderedWarnings = true
			defer func() { proc.WarningColumnGroup, proc.WarningColumnOrdinal = previousGroup, previousColumn }()
		}
	}
	pos := 0
	for i, exec := range execs {
		if orderedWarnings {
			proc.WarningColumnOrdinal = uint32(i)
		}
		if p != nil && pos < len(p.columns) && i == p.columns[pos] {
			if pos == 0 {
				err := proc.WithSequenceGate(func(child *process.Process) error {
					child.WarningRowOffset = proc.WarningRowOffset
					child.WarningColumnGroup = proc.WarningColumnGroup
					return p.evalRows(child, input, execs)
				})
				if err != nil {
					return err
				}
			}
			output.Vecs[i] = p.values[pos]
			pos++
			continue
		}
		v, err := exec.Eval(proc, batches, nil)
		if err != nil {
			return err
		}
		output.Vecs[i] = v
	}
	return nil
}

// Time arithmetic can inherit the precision of a nested clock. A cast
// sets an explicit output scale and stops that propagation.
func dynamicTemporalScale(exec ExpressionExecutor) bool {
	fn, ok := exec.(*FunctionExpressionExecutor)
	if !ok || !fn.resultType.IsTemporal() || fn.fid == function.CAST {
		return false
	}
	if fn.timeDependent && len(fn.parameterExecutor) > 0 {
		_, literal := fn.parameterExecutor[0].(*FixedVectorExpressionExecutor)
		return !literal
	}
	return slices.ContainsFunc(fn.parameterExecutor, dynamicTemporalScale)
}

func (p *SequenceProjection) evalRows(proc *process.Process, input *batch.Batch, execs []ExpressionExecutor) error {
	offset, column := proc.WarningRowOffset, proc.WarningColumnOrdinal
	defer func() { proc.WarningRowOffset, proc.WarningColumnOrdinal = offset, column }()
	for row := 0; row < input.RowCount(); row++ {
		proc.WarningRowOffset = offset + uint64(row)
		window, err := input.Window(row, row+1)
		if err != nil {
			return err
		}
		batches := []*batch.Batch{window}
		for j, col := range p.columns {
			if proc.WarningColumnGroup != 0 {
				proc.WarningColumnOrdinal = uint32(col)
			}
			v, err := execs[col].Eval(proc, batches, nil)
			if err != nil {
				return err
			}
			dst := p.values[j]
			if row == 0 {
				typ := *v.GetType()
				// A downstream operator may retain the first batch's type.
				// A sequence-dependent clock precision can span 0..6 across
				// batches. Each value is already rounded by the clock function.
				if dynamicTemporalScale(execs[col]) {
					typ.Scale = 6
				}
				if dst == nil {
					dst = vector.NewVec(typ)
					p.values[j] = dst
				} else {
					dst.Reset(typ)
				}
			}
			if err = dst.UnionOne(v, 0, proc.Mp()); err != nil {
				return err
			}
		}
	}
	return nil
}

func (p *SequenceProjection) Free(proc *process.Process) {
	if p != nil {
		for _, v := range p.values {
			v.Free(proc.Mp())
		}
	}
}
