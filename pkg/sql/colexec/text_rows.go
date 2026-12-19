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
	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// textRows borrows the producing executor's mask for the lifetime of its
// result. A folded scalar broadcasts, regardless of the next batch length.
type textRows struct {
	mask *bitmap.Bitmap
	all  bool
}

func (r textRows) contains(i uint64) bool { return r.all || r.mask != nil && r.mask.Contains(i) }

// The second result is a build-time capability, independent of the current
// batch. Ordinary expressions never allocate a mask or split buffers.
func executorTextRows(e ExpressionExecutor) (textRows, bool) {
	for {
		switch x := e.(type) {
		case *memoExpressionExecutor:
			return x.state.textRows, x.state.hasTextRows
		case *memoRootExpressionExecutor:
			e = x.executor
		case *dependentScalarReference:
			e = x.ExpressionExecutor
		case *dependentScalarExecutor:
			e = x.ExpressionExecutor
		case *dependentValueReference:
			cell := &x.frame.cells[x.index]
			if cell.executor == nil {
				return textRows{all: cell.textInput}, cell.textInput
			}
			e = cell.executor
		case fusedExpressionExecutor:
			e = x.genericRoot()
		case *deferredJoinConstantExecutor:
			e = x.executor
		case *FixedVectorExpressionExecutor:
			return textRows{all: x.textLiteral}, x.textLiteral
		case *ColumnExpressionExecutor:
			if x.textColumn != nil {
				return x.textColumn.rows, true
			}
			return textRows{}, false
		case *FunctionExpressionExecutor:
			if s := x.textRows; s != nil && s.forward {
				return s.rows, true
			}
			return textRows{}, false
		default:
			return textRows{}, false
		}
	}
}

type stringSelection struct {
	rows             textRows
	source           int
	consume, forward bool
	textArms         []bool
	selected         bitmap.Bitmap
	split            *stringSplit
}

func (expr *FunctionExpressionExecutor) bindTextRows(planExpr *plan.Expr) {
	fn := planExpr.GetF()
	binary := types.StaticStringDomain(expr.resultType) == types.StringDomainBinary
	switch expr.fid {
	case function.COALESCE, function.CASE:
		if !binary {
			return
		}
		first := 0
		if expr.fid == function.CASE {
			var forward bool
			first, _, forward = function.SelectedStringArgument(planExpr, expr.fid)
			if !forward {
				return
			}
		}
		for i := first; i < len(fn.Args); i++ {
			text := function.TextRowSource(fn.Args[i])
			if _, ok := executorTextRows(expr.parameterExecutor[i]); !text && !ok {
				continue
			}
			if expr.textRows == nil {
				expr.textRows = &stringSelection{source: -1, forward: true, textArms: make([]bool, len(fn.Args))}
			}
			expr.textRows.textArms[i] = text
		}
	default:
		i, consume, forward := function.SelectedStringArgument(planExpr, expr.fid)
		if expr.fid == function.CAST && !fn.SyntaxExplicitCast && int32(expr.overloadID) == 0 && binary {
			i, forward = 0, true
		}
		if i < 0 || i >= len(expr.parameterExecutor) || types.StaticStringDomain(expr.parameterTypes[i]) != types.StringDomainBinary {
			return
		}
		if _, ok := executorTextRows(expr.parameterExecutor[i]); ok {
			expr.textRows = &stringSelection{source: i, consume: consume, forward: forward}
		}
	}
}

func (expr *FunctionExpressionExecutor) armRows(i int) textRows {
	if expr.textRows.textArms[i] {
		return textRows{all: true}
	}
	r, _ := executorTextRows(expr.parameterExecutor[i])
	return r
}

// recordTextArm marks the chosen non-NULL values from an operand.
func (expr *FunctionExpressionExecutor) recordTextArm(i int, chosen *bitmap.Bitmap, n int) error {
	s := expr.textRows
	if s == nil || chosen.IsEmpty() || expr.parameterResults[i].IsConstNull() {
		return nil
	}
	child := expr.armRows(i)
	if !child.all && child.mask == nil {
		return nil
	}
	if s.rows.mask == nil {
		if err := s.selected.InitWithSize(int64(n), expr.m); err != nil {
			return err
		}
		s.rows.mask = &s.selected
	}
	nulls := expr.parameterResults[i].GetNulls()
	for w := 0; w < s.selected.NumWords(); w++ {
		picked := chosen.Word(w)
		// remaining_before & ~remaining_after == remaining_before & ~nulls.
		if !nulls.IsEmpty() {
			picked &^= nulls.GetBitmap().Word(w)
		}
		if !child.all {
			picked &= child.mask.Word(w)
		}
		if w == s.selected.NumWords()-1 && n%64 != 0 {
			picked &= 1<<uint(n%64) - 1
		}
		s.selected.OrWord(w, picked)
	}
	return nil
}

func (s *stringSelection) free(mp *mpool.MPool) {
	s.selected.Free()
	if x := s.split; x != nil {
		x.text.Free()
		x.binary.Free()
		x.gather.free(mp)
		x.textResult.Free()
		x.binaryResult.Free()
	}
}

type stringSplit struct {
	text, binary             bitmap.Bitmap
	gather                   parameterGather
	textResult, binaryResult vector.FunctionResultWrapper
}

func textViewType(typ types.Type) types.Type {
	if !typ.Oid.IsMySQLString() {
		return typ
	}
	if typ.Oid == types.T_blob || typ.Oid == types.T_text {
		typ.Oid = types.T_text
	} else {
		typ.Oid = types.T_varchar
	}
	typ.Charset = types.CharsetUTF8
	return typ
}

// Only the kernel sees the text view. The output OID also controls byte
// limits in the padding, INSERT and QUOTE kernels.
func (expr *FunctionExpressionExecutor) runTextKernel(params []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, n int) error {
	expr.publishArgumentIsBin(result)
	if result.ArgumentIsBin(0) {
		saved := expr.argumentIsBin[0]
		defer func() { expr.argumentIsBin[0] = saved }()
		expr.argumentIsBin[0] = false
	}
	input := params[0]
	view := *input
	view.SetType(textViewType(*input.GetType()))
	params[0] = &view
	out := result.GetResultVector()
	typ := *out.GetType()
	out.SetType(textViewType(typ))
	defer func() {
		params[0] = input
		out.SetType(typ)
	}()
	return expr.evalFn(params, result, proc, n)
}

// The parent selection has already been gathered. Translate its physical
// positions once, then split only the kernel arguments, never their executors.
func (expr *FunctionExpressionExecutor) evalStringKernel(params []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, n int, active *bitmap.Bitmap) error {
	s := expr.textRows
	r, _ := executorTextRows(expr.parameterExecutor[s.source])
	if s.forward {
		s.rows = r
	}
	if !s.consume || !r.all && (r.mask == nil || r.mask.IsEmpty()) {
		return expr.evalFn(params, result, proc, n)
	}
	if r.all || active == nil && r.mask.Count() == n {
		return expr.runTextKernel(params, result, proc, n)
	}
	if s.split == nil {
		s.split = &stringSplit{
			textResult:   vector.NewFunctionResultWrapper(expr.resultType, expr.m),
			binaryResult: vector.NewFunctionResultWrapper(expr.resultType, expr.m),
		}
	}
	x := s.split
	mask := r.mask
	if active != nil {
		if err := x.text.InitWithSize(int64(n), expr.m); err != nil {
			return err
		}
		it := active.IteratorValue()
		for j := 0; j < n && it.HasNext(); j++ {
			if r.contains(it.Next()) {
				x.text.Add(uint64(j))
			}
		}
		mask = &x.text
		if mask.IsEmpty() {
			return expr.evalFn(params, result, proc, n)
		}
		if mask.Count() == n {
			return expr.runTextKernel(params, result, proc, n)
		}
	}
	if err := x.binary.InitWith(mask, expr.m); err != nil {
		return err
	}
	x.binary.Negate()
	text, err := x.gather.gather(expr, params, mask)
	if err != nil {
		return err
	}
	if err = x.textResult.PreExtendAndReset(mask.Count()); err != nil {
		return err
	}
	if err = expr.runTextKernel(text, x.textResult, proc, mask.Count()); err != nil {
		return err
	}
	bin, err := x.gather.gather(expr, params, &x.binary)
	if err != nil {
		return err
	}
	if err = x.binaryResult.PreExtendAndReset(x.binary.Count()); err != nil {
		return err
	}
	expr.publishArgumentIsBin(x.binaryResult)
	if err = expr.evalFn(bin, x.binaryResult, proc, x.binary.Count()); err != nil {
		return err
	}
	return mergeMaskedVectors(result.GetResultVector(), x.textResult.GetResultVector(), x.binaryResult.GetResultVector(), mask, n, expr.m)
}

func mergeMaskedVectors(dst, textVec, binVec *vector.Vector, textMask *bitmap.Bitmap, length int, mp *mpool.MPool) error {
	dst.ResetWithSameType()
	var ti, bi int64
	for i := 0; i < length; i++ {
		src, pos := binVec, bi
		if textMask.Contains(uint64(i)) {
			src, pos = textVec, ti
			ti++
		} else {
			bi++
		}
		if err := dst.UnionOne(src, pos, mp); err != nil {
			return err
		}
	}
	return nil
}

// Projection outputs are evaluated in order. This executor borrows the
// earlier sibling's mask, owns only its BOOL vector and never calls the sibling.
type textRowsProjection struct {
	source ExpressionExecutor
	result vector.FunctionResultWrapper
}

func (p *textRowsProjection) Eval(_ *process.Process, b []*batch.Batch, _ *bitmap.Bitmap) (*vector.Vector, error) {
	n := expressionRowCount(b)
	if err := p.result.PreExtendAndReset(n); err != nil {
		return nil, err
	}
	r, _ := executorTextRows(p.source)
	v := p.result.GetResultVector()
	values := vector.MustFixedColWithTypeCheck[bool](v)
	for i := range values {
		values[i] = r.contains(uint64(i))
	}
	return v, nil
}
func (p *textRowsProjection) EvalWithoutResultReusing(proc *process.Process, b []*batch.Batch, sel *bitmap.Bitmap) (*vector.Vector, error) {
	v, err := p.Eval(proc, b, sel)
	if err == nil {
		p.result.SetResultVector(nil)
	}
	return v, err
}
func (p *textRowsProjection) Free()            { p.result.Free() }
func (*textRowsProjection) ResetForNextQuery() {}
func (*textRowsProjection) IsColumnExpr() bool { return false }
func (*textRowsProjection) TypeName() string   { return "selected text rows" }

type textRowColumn struct {
	pos  int
	rows textRows
	mask bitmap.Bitmap
}

func projectedTextColumn(expr *plan.Expr, typ types.Type) *plan.ColRef {
	if types.StaticStringDomain(typ) == types.StringDomainBinary {
		return function.TextRowsSlot(expr)
	}
	return nil
}

func textMaskVector(b *batch.Batch, pos int) (*vector.Vector, error) {
	if pos < 0 || pos >= len(b.Vecs) || b.Vecs[pos] == nil || b.Vecs[pos].GetType().Oid != types.T_bool {
		return nil, moerr.NewInternalErrorNoCtx("invalid projected text mask")
	}
	return b.Vecs[pos], nil
}

func (c *textRowColumn) read(b *batch.Batch, mp *mpool.MPool) error {
	c.rows = textRows{}
	v, err := textMaskVector(b, c.pos)
	if err != nil {
		return err
	}
	if v.IsConst() {
		c.rows.all = !v.IsConstNull() && vector.GetFixedAtNoTypeCheck[bool](v, 0)
		return nil
	}
	if err := c.mask.InitWithBools(vector.MustFixedColWithTypeCheck[bool](v), v.GetNulls().GetBitmap(), mp); err != nil {
		return err
	}
	c.rows.mask = &c.mask
	return nil
}
