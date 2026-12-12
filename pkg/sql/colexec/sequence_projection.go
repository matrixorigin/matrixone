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
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// SequenceProjection owns the output of expressions that must be evaluated
// together in row order. Ordinary projections need no additional buffers.
type SequenceProjection struct {
	columns []int
	values  []*vector.Vector
}

func sequenceAccess(expr *plan.Expr) (read, write bool) {
	f := expr.GetF()
	if f != nil {
		id, _ := function.DecodeOverloadID(f.GetFunc().GetObj())
		switch id {
		case function.CURRVAL, function.LASTVAL:
			read = true
		case function.NEXTVAL, function.SETVAL:
			write = true
		}
	}
	args := f.GetArgs()
	if list := expr.GetList(); list != nil {
		args = list.List
	}
	for _, arg := range args {
		r, w := sequenceAccess(arg)
		read, write = read || r, write || w
	}
	return
}

// PrepareSequenceProjection preserves vector execution for independent
// reads and writes. Mixed expressions can depend on the preceding row, on
// conditional side effects, or on the sequence name computed for each row.
func PrepareSequenceProjection(exprs []*plan.Expr, execs []ExpressionExecutor) *SequenceProjection {
	var read, write bool
	var cols []int
	for i, expr := range exprs {
		r, w := sequenceAccess(expr)
		if r || w {
			cols = append(cols, i)
		}
		read, write = read || r, write || w
	}
	if !read || !write || bindSequenceReaders(exprs, execs, cols) {
		return nil
	}
	return &SequenceProjection{columns: cols, values: make([]*vector.Vector, len(cols))}
}

// A single unconditional NEXTVAL of a literal sequence already produces the
// entire vector needed by subsequent reads. Bind those readers once, without
// caching a vector across batches or adding another metadata operation.
func bindSequenceReaders(exprs []*plan.Expr, execs []ExpressionExecutor, cols []int) bool {
	var producer *FunctionExpressionExecutor
	var name string
	readers := make([]*FunctionExpressionExecutor, 0, len(cols))
	for _, col := range cols {
		expr, exec := exprs[col], execs[col]
		fn, ok := exec.(*FunctionExpressionExecutor)
		for ok && fn.fid == function.CAST {
			expr = expr.GetF().Args[0]
			fn, ok = fn.parameterExecutor[0].(*FunctionExpressionExecutor)
		}
		if !ok {
			return false
		}
		switch fn.fid {
		case function.NEXTVAL:
			if producer != nil {
				return false
			}
			name = expr.GetF().Args[0].GetLit().GetSval()
			if name == "" {
				return false
			}
			producer = fn
			continue
		case function.CURRVAL:
			if name == "" || expr.GetF().Args[0].GetLit().GetSval() != name {
				return false
			}
		case function.LASTVAL:
			if producer == nil {
				return false
			}
		default:
			return false
		}
		readers = append(readers, fn)
	}
	for _, reader := range readers {
		// The binding has the lifetime of the projection. Keep it when a
		// prepared statement resets the per-query function state.
		reader.resetFn = func() error { return nil }
		reader.evalFn = func(_ []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, n int, _ *function.FunctionSelectList) error {
			src := producer.resultVector.GetResultVector()
			return result.GetResultVector().UnionBatch(src, 0, n, nil, proc.Mp())
		}
	}
	return true
}

// Eval returns vectors borrowed from the expression executors or this
// projection. Both the standalone operator and fused projections use it.
func (p *SequenceProjection) Eval(proc *process.Process, input *batch.Batch, execs []ExpressionExecutor, output *batch.Batch) error {
	batches := []*batch.Batch{input}
	pos := 0
	for i, exec := range execs {
		if p != nil && pos < len(p.columns) && i == p.columns[pos] {
			if pos == 0 {
				err := proc.WithSequenceGate(func(child *process.Process) error {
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

func (p *SequenceProjection) evalRows(proc *process.Process, input *batch.Batch, execs []ExpressionExecutor) error {
	for row := 0; row < input.RowCount(); row++ {
		window, err := input.Window(row, row+1)
		if err != nil {
			return err
		}
		batches := []*batch.Batch{window}
		for j, col := range p.columns {
			v, err := execs[col].Eval(proc, batches, nil)
			if err != nil {
				return err
			}
			dst, typ := p.values[j], v.GetType()
			if dst == nil {
				dst = vector.NewVec(*typ)
				p.values[j] = dst
			} else if row == 0 {
				// A new batch or prepared execution can start at a lower scale.
				dst.Reset(*typ)
			} else if typ.IsTemporal() && typ.Scale > dst.GetType().Scale {
				// Temporal values already store microseconds. Widening the
				// display scale preserves each row's rounded value.
				dst.SetTypeScale(typ.Scale)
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
