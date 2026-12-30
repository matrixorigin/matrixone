// Copyright 2021 Matrix Origin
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
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const decimalChainRows = 256

type decimalChainInput struct {
	// leaf evaluates a row-aligned operand: a column or a shared result
	// (memoExpressionExecutor). It is nil for a constant.
	leaf             ExpressionExecutor
	typ              types.Type
	literal          types.Decimal64
	scale, precision int32
	constant         bool
	// value and narrowVals are the leaf's result for the current
	// evaluation, borrowed from it: its vector, or its int64 coefficients
	// when it delivered them instead (see NarrowDecimalEvaluator).
	value      *vector.Vector
	narrowVals []int64
	// narrowBuf holds one chunk of a leaf's values as int64: of a
	// Decimal128 or Decimal256 leaf when they fit, or of a DICT leaf.
	narrowBuf []int64
	// dictCodes, when not nil, are the codes of the leaf's DICT result for
	// the current evaluation, and dict holds its dictionary as int64
	// coefficients: the int64 path reads the leaf through them instead of
	// expanding its rows. dict is allocated with narrowBuf, once.
	dictCodes []uint8
	dict      *[256]int64
	dictLen   int
}
type decimalChainNode struct {
	left, right int
	op          int32
	typ         types.Type
	precision   int32
	scratch     *vector.Vector
	// On the int64 path, a node whose row-aligned operands all read one
	// DICT result is evaluated once per dictionary entry: dictCodes are
	// those codes for the current evaluation, dict[:dictLen] its result per
	// entry. dict is allocated with the narrow buffers, once.
	dictCodes []uint8
	dict      *[256]int64
	dictLen   int
}

// Negative references identify borrowed leaves; nonnegative references identify
// committed postorder nodes. This description is bounded at preparation.
type decimalChainExecutor struct {
	root   *FunctionExpressionExecutor
	inputs []decimalChainInput
	nodes  []decimalChainNode
	visits int
	casts  int
	// narrow holds one int64 chunk per node when no leaf needs rescaling:
	// the chain is then first evaluated in int64, checked, and only a chunk
	// with a value or result outside int64 is evaluated again in the nodes'
	// declared types (see narrowChunk).
	narrow [][]int64
	// narrowConst holds each constant leaf's coefficient for the int64 path.
	narrowConst []int64
	// narrowOut holds EvalNarrow's result, for narrowRows rows; narrowRows
	// is -1 when it does not hold the last evaluation's result. Like the
	// nodes' scratch it comes from root.m, the expression's accounted pool
	// when it has one, and lives until a fallback, an error, or the next
	// query.
	narrowOut  *vector.Vector
	narrowRows int

	// Set by evalDictNodes for this batch only. If true, every node
	// requiring row evaluation multiplies a dictionary by a row slice.
	dictProducts bool
}

func (e *decimalChainExecutor) domain(ref int) (int32, int32) {
	if ref < 0 {
		v := e.inputs[-ref-1]
		return v.precision, v.scale
	}
	v := e.nodes[ref]
	return v.precision, v.typ.Scale
}
func (e *decimalChainExecutor) prepare(expr *plan.Expr, executor ExpressionExecutor, align int32) (int, bool) {
	e.visits++
	if e.visits > 32 {
		return 0, false
	}
	if expr == nil || expr.AuxId != 0 {
		return 0, false
	}
	// Bypass a cast only after proving its original precision boundary.
	// Scale-increasing column casts are admitted only under exact ADD/SUB alignment.
	if f := decimalCall(expr, function.CAST); f != nil {
		fn, ok := executor.(*FunctionExpressionExecutor)
		if ok && len(f.Args) == 2 && len(fn.parameterExecutor) == 2 && fn.overloadID == f.Func.Obj && !f.SyntaxExplicitCast {
			_, overload := function.DecodeOverloadID(f.Func.Obj)
			source := f.Args[0].Typ
			if overload == 0 && types.T(source.Id).IsDecimal() && types.T(expr.Typ.Id).IsDecimal() && expr.Typ.Scale >= source.Scale && expr.Typ.Width-expr.Typ.Scale >= source.Width-source.Scale && types.T(expr.Typ.Id).TypeLen() >= types.T(source.Id).TypeLen() {
				if expr.Typ.Scale > source.Scale && align < expr.Typ.Scale {
					return 0, false
				}
				ref, ok := e.prepare(f.Args[0], fn.parameterExecutor[0], align)
				if !ok {
					return 0, false
				}
				width, scale := e.domain(ref)
				if width-max(scale-expr.Typ.Scale, 0) > expr.Typ.Width {
					return 0, false
				}
				if expr.Typ.Id != source.Id || expr.Typ.Scale != source.Scale {
					e.casts++
				}
				return ref, true
			}
		}
	}
	if decimalLiteral(expr) {
		scale := expr.Typ.Scale
		if align >= 0 {
			scale = align
		}
		v, ok := decimalMulSubLiteralValue(expr, executor, scale)
		if !ok {
			return 0, false
		}
		signed := int64(v)
		magnitude := uint64(signed)
		if signed < 0 {
			magnitude = 0 - magnitude
		}
		precision := int32(1)
		for magnitude >= 10 {
			precision++
			magnitude /= 10
		}
		e.inputs = append(e.inputs, decimalChainInput{literal: v, precision: precision, scale: scale, constant: true})
		return -len(e.inputs), true
	}
	if leaf, typ, ok := decimalChainLeaf(expr, executor); ok {
		if typ.Scale < 0 || typ.Width <= 0 || typ.Width > min(typ.Oid.ToType().Width, 65) || (align >= 0 && align < typ.Scale) {
			return 0, false
		}
		width := typ.Width
		if typ.Oid == types.T_decimal64 && width == 18 {
			width = 19
		}
		if typ.Oid == types.T_decimal128 && width == 38 {
			width = 39
		}
		scale := typ.Scale
		if align >= 0 {
			width += align - scale
			scale = align
		}
		e.inputs = append(e.inputs, decimalChainInput{leaf: leaf, typ: typ, precision: width, scale: scale})
		return -len(e.inputs), true
	}
	f := expr.GetF()
	fn, ok := executor.(*FunctionExpressionExecutor)
	if f == nil || f.Func == nil || !ok || len(f.Args) != 2 || len(fn.parameterExecutor) != 2 || fn.overloadID != f.Func.Obj || !types.T(expr.Typ.Id).IsDecimal() {
		return 0, false
	}
	op, _ := function.DecodeOverloadID(f.Func.Obj)
	if op != function.PLUS && op != function.MINUS && op != function.MULTI {
		return 0, false
	}
	childAlign := int32(-1)
	if op != function.MULTI {
		childAlign = expr.Typ.Scale
	}
	left, ok := e.prepare(f.Args[0], fn.parameterExecutor[0], childAlign)
	if !ok {
		return 0, false
	}
	right, ok := e.prepare(f.Args[1], fn.parameterExecutor[1], childAlign)
	if !ok {
		return 0, false
	}
	lw, ls := e.domain(left)
	rw, rs := e.domain(right)
	precision := max(lw, rw) + 1
	scale := ls
	if op == function.MULTI {
		precision = lw + rw
		scale = ls + rs
		if scale > 12 {
			return 0, false
		}
	} else if ls != rs {
		return 0, false
	}
	// The full declared domain must pass the original intermediate boundary,
	// even when a later operation could cancel or round its result.
	if scale != expr.Typ.Scale || precision > expr.Typ.Width || precision > 65 || (align >= 0 && align != scale) || len(e.nodes) >= 4 {
		return 0, false
	}
	oid := types.T_decimal64
	if precision > 18 {
		oid = types.T_decimal128
	}
	if precision > 38 {
		oid = types.T_decimal256
	}
	e.nodes = append(e.nodes, decimalChainNode{left: left, right: right, op: op, typ: types.New(oid, precision, scale), precision: precision})
	return len(e.nodes) - 1, true
}

// prepareDecimalChain returns the chain executor for expr, or nil when expr
// is not a bounded chain over row-aligned leaves. A single node without casts
// is admitted only when it runs in int64 to a result wider than Decimal64: a
// reader can then take the result as int64 instead of the wide vector.
// Otherwise the generic or typed kernel computes it as well.
func prepareDecimalChain(expr *plan.Expr, executor ExpressionExecutor) *decimalChainExecutor {
	root, ok := executor.(*FunctionExpressionExecutor)
	if !ok || root == nil || expr == nil {
		return nil
	}
	f := expr.GetF()
	if f == nil || f.Func == nil || !types.T(expr.Typ.Id).IsDecimal() {
		return nil
	}
	op, _ := function.DecodeOverloadID(f.Func.Obj)
	if op != function.PLUS && op != function.MINUS && op != function.MULTI {
		return nil
	}
	e := &decimalChainExecutor{root: root, narrowRows: -1}
	ref, ok := e.prepare(expr, executor, -1)
	if !ok || ref != len(e.nodes)-1 || len(e.nodes) < 1 || len(e.inputs) > 5 {
		return nil
	}
	rowAligned := false
	for _, input := range e.inputs {
		rowAligned = rowAligned || !input.constant
	}
	if !rowAligned {
		return nil
	}
	e.prepareNarrow()
	if len(e.nodes) == 1 && e.casts == 0 && (e.narrow == nil || root.resultType.Oid == types.T_decimal64) {
		return nil
	}
	return e
}

// prepareNarrow enables the int64 path when no leaf needs rescaling: each
// row-aligned leaf is a decimal at its node's scale, and each constant is
// already a Decimal64 coefficient at its node's scale. The nodes are PLUS,
// MINUS and MULTI over aligned scales (prepare admits nothing else), so an
// int64 result is the exact coefficient of the declared result whenever it
// fits.
func (e *decimalChainExecutor) prepareNarrow() {
	e.narrowConst = make([]int64, len(e.inputs))
	for i := range e.inputs {
		input := &e.inputs[i]
		if input.constant {
			e.narrowConst[i] = int64(input.literal)
			continue
		}
		if input.typ.Scale != input.scale {
			e.narrowConst = nil
			return
		}
		switch input.typ.Oid {
		case types.T_decimal64, types.T_decimal128, types.T_decimal256:
			input.narrowBuf = make([]int64, decimalChainRows)
			input.dict = new([256]int64)
		default:
			e.narrowConst = nil
			return
		}
	}
	e.narrow = make([][]int64, len(e.nodes))
	for i := range e.narrow {
		e.narrow[i] = make([]int64, decimalChainRows)
		e.nodes[i].dict = new([256]int64)
	}
}

// narrowOperand returns ref's int64 coefficients for rows start..start+count
// and its row mask: -1 when row-aligned, 0 for a constant. It reports false
// when a leaf's value there does not fit int64.
func (e *decimalChainExecutor) narrowOperand(ref, start, count int) ([]int64, int, bool) {
	if ref >= 0 {
		node := &e.nodes[ref]
		if node.dictCodes != nil {
			return gatherDictChunk(e.narrow[ref][:count], node.dict, node.dictCodes[start:start+count]), -1, true
		}
		return e.narrow[ref][:count], -1, true
	}
	i := -ref - 1
	v := &e.inputs[i]
	if v.constant {
		return e.narrowConst[i : i+1], 0, true
	}
	if v.narrowVals != nil {
		return v.narrowVals[start : start+count], -1, true
	}
	if v.dictCodes != nil {
		return gatherDictChunk(v.narrowBuf[:count], v.dict, v.dictCodes[start:start+count]), -1, true
	}
	switch v.typ.Oid {
	case types.T_decimal64:
		// A Decimal64 is its int64 coefficient.
		return vector.MustFixedColNoTypeCheck[int64](v.value)[start : start+count], -1, true
	case types.T_decimal128:
		buf := v.narrowBuf[:count]
		ok := function.NarrowDecimal128Chunk(vector.MustFixedColNoTypeCheck[types.Decimal128](v.value)[start:start+count], buf)
		return buf, -1, ok
	case types.T_decimal256:
		buf := v.narrowBuf[:count]
		ok := function.NarrowDecimal256Chunk(vector.MustFixedColNoTypeCheck[types.Decimal256](v.value)[start:start+count], buf)
		return buf, -1, ok
	}
	return nil, 0, false
}

// evalChunk dispatches once per chunk, keeping the row loops and the
// ordinary chunk evaluator independent of the dictionary product path.
func (e *decimalChainExecutor) evalChunk(start, count int, last []int64) bool {
	if e.dictProducts {
		return e.narrowProductChunk(start, count, last)
	}
	return e.narrowChunk(start, count, last)
}

// narrowChunk evaluates rows start..start+count of the chain in int64 and
// stores the result in last. It reports false when a leaf's value or a node's
// exact result for some row does not fit int64; last is then unspecified.
func (e *decimalChainExecutor) narrowChunk(start, count int, last []int64) bool {
	var bad uint64
	for i := range e.nodes {
		node := &e.nodes[i]
		if node.dictCodes != nil {
			// Its operands are read only through it; the last node's rows
			// are gathered into last.
			if i == len(e.nodes)-1 {
				gatherDictChunk(last, node.dict, node.dictCodes[start:start+count])
			}
			continue
		}
		x, xm, ok := e.narrowOperand(node.left, start, count)
		if !ok {
			return false
		}
		y, ym, ok := e.narrowOperand(node.right, start, count)
		if !ok {
			return false
		}
		dst := e.narrow[i][:count]
		if i == len(e.nodes)-1 {
			dst = last
		}
		bad |= function.DecimalInt64Chunk(node.op, x, y, dst, xm, ym)
	}
	return bad == 0
}

// dictSource returns the fixed coefficient table and codes of a dictionary
// operand. Non-dictionary operands have nil codes.
func (e *decimalChainExecutor) dictSource(ref int) (*[256]int64, []uint8) {
	if ref >= 0 {
		node := &e.nodes[ref]
		return node.dict, node.dictCodes
	}
	v := &e.inputs[-ref-1]
	return v.dict, v.dictCodes
}

// narrowProductChunk follows narrowChunk's postorder and overflow rule.
// evalDictNodes already evaluated the dictionary-only nodes. Each remaining
// node has one dictionary input and one nonconstant, row-aligned input.
func (e *decimalChainExecutor) narrowProductChunk(start, count int, last []int64) bool {
	var bad uint64
	for i := range e.nodes {
		node := &e.nodes[i]
		if node.dictCodes != nil {
			continue
		}
		flat := node.left
		table, codes := e.dictSource(node.right)
		if codes == nil {
			flat = node.right
			table, codes = e.dictSource(node.left)
		}
		x, _, ok := e.narrowOperand(flat, start, count)
		if !ok {
			return false
		}
		dst := e.narrow[i][:count]
		if i == len(e.nodes)-1 {
			dst = last
		}
		bad |= function.DecimalInt64MulDictChunk(x, table, codes[start:start+count], dst)
	}
	return bad == 0
}

// loadLeaves evaluates the row-aligned leaves for n rows. With narrow, a
// leaf that can deliver int64 coefficients does. It reports false when the
// chain must leave these rows to its generic root: a leaf is constant, has a
// NULL or differs from its declared type.
func (e *decimalChainExecutor) loadLeaves(p *process.Process, b []*batch.Batch, n int, narrow bool) (bool, error) {
	for i := range e.inputs {
		v := &e.inputs[i]
		if v.constant {
			continue
		}
		v.value, v.narrowVals = nil, nil
		if narrow {
			if src, ok := v.leaf.(NarrowDecimalEvaluator); ok {
				vals, ok, err := src.EvalNarrow(p, b)
				if err != nil {
					return false, err
				}
				if ok && len(vals) == n {
					v.narrowVals = vals
					continue
				}
			}
		}
		if ok, err := e.loadLeafVector(p, b, v, n); err != nil || !ok {
			return false, err
		}
		if narrow && v.value.IsDict() {
			v.loadDict()
		}
	}
	if narrow {
		e.evalDictNodes()
	}
	return true, nil
}

// gatherDictChunk sets buf[j] to table[codes[j]] and returns buf.
func gatherDictChunk(buf []int64, table *[256]int64, codes []uint8) []int64 {
	codes = codes[:len(buf)]
	for j, c := range codes {
		buf[j] = table[c]
	}
	return buf
}

// dictOperand returns ref's codes and its value per dictionary entry when
// ref reads a DICT result through the int64 path, or its one value, with
// nil codes, when ref is a constant. ok is false otherwise.
func (e *decimalChainExecutor) dictOperand(ref int) (codes []uint8, vals []int64, ok bool) {
	if ref >= 0 {
		node := &e.nodes[ref]
		return node.dictCodes, node.dict[:node.dictLen], node.dictCodes != nil
	}
	i := -ref - 1
	v := &e.inputs[i]
	if v.constant {
		return nil, e.narrowConst[i : i+1], true
	}
	return v.dictCodes, v.dict[:v.dictLen], v.dictCodes != nil
}

// evalDictNodes evaluates, once per dictionary entry, each node whose
// operands are constants and DICT reads of one result (the same codes),
// with at least one such read. A node whose result for some entry does not
// fit int64 is left to the rows, which may not hold that entry.
func (e *decimalChainExecutor) evalDictNodes() {
	products, results := 0, 0
	for i := range e.nodes {
		node := &e.nodes[i]
		node.dictCodes = nil
		xc, x, xok := e.dictOperand(node.left)
		yc, y, yok := e.dictOperand(node.right)
		if xc == nil && yc == nil {
			continue
		}
		if !xok || !yok {
			// Only a nonconstant row operand fails dictOperand. The
			// other operand has codes, so it is the sole dictionary.
			if node.op == function.MULTI {
				products++
			}
			continue
		}
		codes, ndv, xm, ym := xc, len(x), -1, -1
		switch {
		case xc == nil:
			codes, ndv, xm = yc, len(y), 0
		case yc == nil:
			ym = 0
		case len(xc) != len(yc) || len(x) != len(y) || len(xc) > 0 && &xc[0] != &yc[0]:
			continue
		}
		if function.DecimalInt64Chunk(node.op, x, y, node.dict[:ndv], xm, ym) != 0 {
			continue
		}
		node.dictCodes, node.dictLen = codes, ndv
		results++
	}
	// Keep the existing evaluator for flat or mixed arithmetic, different
	// dictionaries at one node and failed per-entry operations.
	e.dictProducts = products > 0 && products+results == len(e.nodes)
}

// loadDict sets dictCodes and dict from v.value, a NULL-free DICT result,
// when every dictionary entry fits int64; otherwise the leaf is read as
// FLAT.
func (v *decimalChainInput) loadDict() {
	var table []int64
	ok := false
	switch v.typ.Oid {
	case types.T_decimal64:
		entries := vector.DictFixedEntries[int64](v.value)
		table = v.dict[:len(entries)]
		ok = copy(table, entries) == len(table)
	case types.T_decimal128:
		entries := vector.DictFixedEntries[types.Decimal128](v.value)
		table = v.dict[:len(entries)]
		ok = function.NarrowDecimal128Chunk(entries, table)
	case types.T_decimal256:
		entries := vector.DictFixedEntries[types.Decimal256](v.value)
		table = v.dict[:len(entries)]
		ok = function.NarrowDecimal256Chunk(entries, table)
	}
	if ok {
		v.dictCodes, v.dictLen = v.value.DictCodes(), len(table)
	}
}

func (e *decimalChainExecutor) loadLeafVector(p *process.Process, b []*batch.Batch, v *decimalChainInput, n int) (bool, error) {
	value, err := v.leaf.Eval(p, b, nil)
	if err != nil {
		return false, err
	}
	v.value = value
	return decimalChainSource(value, v.typ, n), nil
}

// leafVectors gives every row-aligned leaf its vector in the declared
// representation, for the declared path. It is the one point where an
// evaluation leaves the int64 path: what that path borrowed from the leaves
// is dropped first, because a DICT leaf is flattened here, in place, which
// frees an owned leaf's codes. A leaf that delivered int64 coefficients is
// evaluated again, which for a shared result reuses its evaluation.
func (e *decimalChainExecutor) leafVectors(p *process.Process, b []*batch.Batch, n int) (bool, error) {
	e.dropNarrowBorrows()
	for i := range e.inputs {
		v := &e.inputs[i]
		if v.constant {
			continue
		}
		if v.value == nil {
			if ok, err := e.loadLeafVector(p, b, v, n); err != nil || !ok {
				return false, err
			}
		}
		if v.value.IsDict() {
			if err := v.value.Flatten(); err != nil {
				return false, err
			}
		}
	}
	return true, nil
}

// dropNarrowBorrows forgets what the int64 path borrowed from the leaf
// results: DICT codes, the per-entry results computed from them, and int64
// coefficients.
func (e *decimalChainExecutor) dropNarrowBorrows() {
	for i := range e.inputs {
		if !e.inputs[i].constant {
			e.inputs[i].narrowVals, e.inputs[i].dictCodes = nil, nil
		}
	}
	for i := range e.nodes {
		e.nodes[i].dictCodes = nil
	}
}

// dropLeaves forgets the borrowed leaf results after an evaluation.
func (e *decimalChainExecutor) dropLeaves() {
	e.dropNarrowBorrows()
	for i := range e.inputs {
		if !e.inputs[i].constant {
			e.inputs[i].value = nil
		}
	}
}

func (e *decimalChainExecutor) releaseScratch() {
	for i := range e.nodes {
		if v := e.nodes[i].scratch; v != nil {
			v.Free(e.root.m)
			e.nodes[i].scratch = nil
		}
	}
	for i := range e.inputs {
		if e.inputs[i].constant && e.inputs[i].value != nil {
			e.inputs[i].value.Free(e.root.m)
			e.inputs[i].value = nil
		}
	}
	e.releaseNarrowOut()
}

func (e *decimalChainExecutor) releaseNarrowOut() {
	e.narrowRows = -1
	if e.narrowOut != nil {
		e.narrowOut.Free(e.root.m)
		e.narrowOut = nil
	}
}

// narrowResult returns n int64s of narrowOut, from the accounted pool.
func (e *decimalChainExecutor) narrowResult(n int) ([]int64, error) {
	if e.narrowOut == nil {
		v, err := newExpressionOffHeapVector(types.T_int64.ToType(), e.root.m)
		if err != nil {
			return nil, err
		}
		e.narrowOut = v
	}
	// PreExtend reserves rows past the current length.
	e.narrowOut.SetLength(0)
	if err := e.narrowOut.PreExtend(n, e.root.m); err != nil {
		return nil, err
	}
	e.narrowOut.SetLength(n)
	return vector.MustFixedColNoTypeCheck[int64](e.narrowOut), nil
}
func (e *decimalChainExecutor) allocateScratch(rows int) (err error) {
	defer func() {
		if err != nil {
			e.releaseScratch()
		}
	}()
	for i := range e.inputs {
		v := &e.inputs[i]
		if v.constant && v.value == nil {
			v.value, err = newExpressionConstFixed(types.New(types.T_decimal64, min(v.precision, 18), v.scale), v.literal, 1, e.root.m, e.root.allocation)
			if err != nil {
				return err
			}
		}
	}
	for i := 0; i < len(e.nodes)-1; i++ {
		v := &e.nodes[i]
		if v.scratch == nil {
			v.scratch, err = newExpressionOffHeapVector(v.typ, e.root.m)
			if err != nil {
				return err
			}
		}
		if err = v.scratch.PreExtend(rows, e.root.m); err != nil {
			return err
		}
		v.scratch.SetLength(rows)
	}
	return nil
}
func (e *decimalChainExecutor) operand(ref, start int) (*vector.Vector, int) {
	if ref >= 0 {
		return e.nodes[ref].scratch, 0
	}
	v := &e.inputs[-ref-1]
	if v.constant {
		return v.value, 0
	}
	return v.value, start
}

// resultVector prepares the root's result vector for n rows.
func (e *decimalChainExecutor) resultVector(n int) (*vector.Vector, error) {
	e.root.resetResultType(e.root.resultVector)
	if err := e.root.resultVector.PreExtendAndReset(n); err != nil {
		return nil, err
	}
	out := e.root.resultVector.GetResultVector()
	out.SetLength(n)
	return out, nil
}

func (e *decimalChainExecutor) Eval(p *process.Process, b []*batch.Batch, selected *bitmap.Bitmap) (out *vector.Vector, err error) {
	e.narrowRows = -1
	if len(b) == 0 || selected != nil {
		return e.root.Eval(p, b, selected)
	}
	n := expressionRowCount(b)
	if n == 0 {
		return e.root.Eval(p, b, selected)
	}
	// Borrowed leaf results live only through this evaluation, including
	// every early fallback/error path. Constants and scratch have separate
	// ownership.
	defer e.dropLeaves()
	defer func() {
		if err != nil {
			e.releaseScratch()
		}
	}()
	if ok, err := e.loadLeaves(p, b, n, e.narrow != nil); err != nil || !ok {
		if err != nil {
			return nil, err
		}
		return e.root.Eval(p, b, selected)
	}
	if out, err = e.resultVector(n); err != nil {
		return nil, err
	}
	// Once a chunk takes the declared path, so does the rest: leafVectors has
	// dropped the int64 path's borrowed state and may have flattened leaves.
	declared := false
	for start := 0; start < n; start += decimalChainRows {
		count := min(decimalChainRows, n-start)
		if e.narrow != nil && !declared {
			last := e.narrow[len(e.nodes)-1][:count]
			if e.evalChunk(start, count, last) && function.WidenInt64Chunk(last, out, start) {
				continue
			}
		}
		if !declared {
			// The generic root rewrites the whole result if it must take over.
			if ok, err := e.leafVectors(p, b, n); err != nil || !ok {
				if err != nil {
					return nil, err
				}
				return e.root.Eval(p, b, selected)
			}
			if err = e.allocateScratch(min(n, decimalChainRows)); err != nil {
				return nil, err
			}
			declared = true
		}
		for i := range e.nodes {
			node := &e.nodes[i]
			x, xi := e.operand(node.left, start)
			y, yi := e.operand(node.right, start)
			dest, offset := node.scratch, 0
			if i == len(e.nodes)-1 {
				dest, offset = out, start
			}
			if err = function.DecimalArithmeticChunk(node.op, x, y, dest, xi, yi, offset, count); err != nil {
				return nil, err
			}
		}
	}
	return out, nil
}

// EvalNarrow implements NarrowDecimalEvaluator: the chain's int64 path over
// the whole input, failing as soon as one chunk does not fit.
func (e *decimalChainExecutor) EvalNarrow(p *process.Process, b []*batch.Batch) ([]int64, bool, error) {
	e.narrowRows = -1
	if e.narrow == nil || len(b) == 0 {
		return nil, false, nil
	}
	n := expressionRowCount(b)
	if n == 0 {
		return nil, false, nil
	}
	defer e.dropLeaves()
	if ok, err := e.loadLeaves(p, b, n, true); err != nil || !ok {
		return nil, false, err
	}
	// A refusal of the account is returned like any expression result's,
	// so the operator's capacity handling applies.
	out, err := e.narrowResult(n)
	if err != nil {
		e.releaseNarrowOut()
		return nil, false, err
	}
	for start := 0; start < n; start += decimalChainRows {
		end := min(start+decimalChainRows, n)
		if !e.evalChunk(start, end-start, out[start:end]) {
			// The caller evaluates the declared types instead: do not hold
			// this buffer beside their result.
			e.releaseNarrowOut()
			return nil, false, nil
		}
	}
	e.narrowRows = n
	return out, true, nil
}

// widenLastNarrow implements narrowDecimalWidener.
func (e *decimalChainExecutor) widenLastNarrow() (*vector.Vector, error) {
	n := e.narrowRows
	if n < 0 {
		return nil, moerr.NewInternalErrorNoCtx("decimal chain has no int64 result to widen")
	}
	out, err := e.resultVector(n)
	if err != nil {
		return nil, err
	}
	if !function.WidenInt64Chunk(vector.MustFixedColNoTypeCheck[int64](e.narrowOut)[:n], out, 0) {
		return nil, moerr.NewInternalErrorNoCtx("decimal chain result is not a decimal")
	}
	return out, nil
}

func (e *decimalChainExecutor) EvalWithoutResultReusing(p *process.Process, b []*batch.Batch, s *bitmap.Bitmap) (*vector.Vector, error) {
	e.narrowRows = -1
	return e.root.EvalWithoutResultReusing(p, b, s)
}
func (e *decimalChainExecutor) ResetForNextQuery() {
	e.narrowRows = -1
	e.releaseScratch()
	e.root.ResetForNextQuery()
}
func (e *decimalChainExecutor) Free()                                    { e.releaseScratch(); e.root.Free() }
func (e *decimalChainExecutor) IsColumnExpr() bool                       { return false }
func (e *decimalChainExecutor) TypeName() string                         { return "bounded decimal arithmetic" }
func (e *decimalChainExecutor) genericRoot() *FunctionExpressionExecutor { return e.root }

// decimalChainLeaf admits a row-aligned chain operand: a column, or a shared
// result, which its own executor evaluates once for every reader. It returns
// the operand's declared type.
func decimalChainLeaf(expr *plan.Expr, executor ExpressionExecutor) (ExpressionExecutor, types.Type, bool) {
	if expr == nil || expr.AuxId != 0 || !types.T(expr.Typ.Id).IsDecimal() {
		return nil, types.Type{}, false
	}
	switch leaf := executor.(type) {
	case *ColumnExpressionExecutor:
		if expr.GetCol() != nil {
			return leaf, leaf.typ, true
		}
	case *memoExpressionExecutor:
		if typ, err := types.TypeFromPlan(expr.Typ); err == nil {
			return leaf, typ, true
		}
	}
	return nil, types.Type{}, false
}

// decimalChainSource reports whether v is a leaf's full, NULL-free result in
// the leaf's declared representation.
func decimalChainSource(v *vector.Vector, typ types.Type, n int) bool {
	if v == nil || v.Length() != n || v.IsConst() || v.HasNull() {
		return false
	}
	t := v.GetType()
	return t.Oid == typ.Oid && t.Scale == typ.Scale && t.Width <= typ.Width
}
