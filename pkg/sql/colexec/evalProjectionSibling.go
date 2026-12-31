// Copyright 2024 Matrix Origin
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
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// ProjectionSiblings maps duplicate slots to the first equivalent output.
// A nil mapping or a zero entry means the slot runs its own executor.
type ProjectionSiblings []int

const (
	projectionDiscoveryNodes = 512
	projectionIdentityBytes  = 16 << 10
	projectionDiscoveryDepth = 16
)

// Eval borrows read-only results from the current call. Executors retain
// ownership even when several outputs refer to the same vector.
func (sources ProjectionSiblings) Eval(proc *process.Process, execs []ExpressionExecutor, batches []*batch.Batch, mask *bitmap.Bitmap, out []*vector.Vector) error {
	for i, e := range execs {
		if sources != nil && sources[i] != 0 {
			out[i] = out[sources[i]-1]
			continue
		}
		v, err := e.Eval(proc, batches, mask)
		if err != nil {
			return err
		}
		out[i] = v
	}
	return nil
}

// BindProjectionSiblings runs once after executor construction. Keep the
// original executors for reset, cleanup and callers that evaluate directly.
func BindProjectionSiblings(exprs []*plan.Expr, execs []ExpressionExecutor) ProjectionSiblings {
	if len(exprs) < 2 || len(exprs) != len(execs) {
		return nil
	}
	var sources ProjectionSiblings
	first := make(map[string]int)
	// Skip key construction unless two function roots might match.
	// Bits only screen candidates. A collision still needs an exact key.
	var seen, repeated uint64
	for _, e := range execs {
		// Hidden text masks can consume a sibling executor directly.
		if _, ok := e.(*textRowsProjection); ok {
			return nil
		}
		if fn, ok := e.(*FunctionExpressionExecutor); ok {
			bit := uint64(1) << (fn.fid & 63)
			repeated |= seen & bit
			seen |= bit
		}
	}
	if repeated == 0 {
		return nil
	}
	budget := projectionDiscoveryNodes
	for i, e := range execs {
		fn, ok := e.(*FunctionExpressionExecutor)
		if !ok || repeated&(uint64(1)<<(fn.fid&63)) == 0 {
			continue
		}
		expr := exprs[i]
		readsColumn := false
		if !boundedProjectionTree(expr, 0, &budget) ||
			!reusableProjectionExpr(expr, e, &readsColumn) || !readsColumn ||
			expr.ProtoSize() > projectionIdentityBytes {
			continue
		}
		// Include every argument, overload, type attribute and literal flag.
		data, err := expr.Marshal()
		if err != nil {
			continue
		}
		key := string(data)
		if j, ok := first[key]; ok {
			if sources == nil {
				sources = make(ProjectionSiblings, len(exprs))
			}
			sources[i] = j + 1 // One-based so the zero value needs no initialization.
		} else {
			first[key] = i
		}
	}
	return sources
}

// Bound planner provenance as well as executable arguments before encoding.
// In particular, REPEAT can carry a separate string-domain expression.
func boundedProjectionTree(expr *plan.Expr, depth int, budget *int) bool {
	if expr == nil || *budget == 0 || depth > projectionDiscoveryDepth || expr.GetLit().GetSrc() != nil {
		return false
	}
	*budget--
	if src := expr.PreparedNumeric.GetStringDomainSource(); src != nil && !boundedProjectionTree(src, depth+1, budget) {
		return false
	}
	if f := expr.GetF(); f != nil {
		if f.AggConfig != nil || f.RoutineCall != nil || f.Func.GetPubInfo() != nil || f.Func.GetSnapshot() != nil {
			return false
		}
		for _, a := range f.Args {
			if !boundedProjectionTree(a, depth+1, budget) {
				return false
			}
		}
		return true
	}
	return expr.GetCol() != nil || expr.GetLit() != nil || expr.GetT() != nil
}

func reusableProjectionExpr(expr *plan.Expr, e ExpressionExecutor, readsColumn *bool) bool {
	if expr.AuxId < 0 {
		return false
	}
	switch e.(type) {
	case *ColumnExpressionExecutor:
		*readsColumn = true
		return expr.GetCol() != nil && expr.GetCol().RelPos >= 0 && expr.GetCol().ColPos >= 0
	case *FixedVectorExpressionExecutor:
		return expr.GetLit() != nil || expr.GetT() != nil
	}
	fn, ok := pairedExpressionFunction(expr, e)
	if !ok || !plainExpressionFunction(fn) || !safeProjectionCall(expr, fn.fid) {
		return false
	}
	for i, arg := range expr.GetF().Args {
		if !reusableProjectionExpr(arg, fn.parameterExecutor[i], readsColumn) {
			return false
		}
	}
	return true
}

// Purity alone does not exclude warnings. Restrict reuse to operations
// whose diagnostics cannot be observed independently on a successful call.
func safeProjectionCall(expr *plan.Expr, fid int32) bool {
	f := expr.GetF()
	_, overload := function.DecodeOverloadID(f.Func.Obj)
	if !function.IsEffectFreeCall(f) {
		return false
	}
	args := f.Args
	switch fid {
	case function.LENGTH:
		return overload <= 2 && len(args) == 1 && orLikeStringType(args[0])
	case function.REPEAT:
		return overload == 0 && len(args) == 2 && orLikeStringType(args[0]) && types.T(args[1].Typ.Id) == types.T_int64
	case function.LOWER, function.UPPER, function.CONCAT:
		for _, a := range args {
			if !orLikeStringType(a) {
				return false
			}
		}
		return overload == 0
	case function.PLUS, function.MINUS, function.MULTI:
		return len(args) == 2 && types.T(expr.Typ.Id).IsInteger() &&
			types.T(args[0].Typ.Id).IsInteger() && types.T(args[1].Typ.Id).IsInteger()
	case function.CAST:
		// Only ordinary and explicit integer formatting into an untruncated varchar.
		return overload <= 1 && len(args) == 2 && types.T(args[0].Typ.Id).IsInteger() &&
			types.T(expr.Typ.Id) == types.T_varchar && expr.Typ.Width >= 20 &&
			args[1].GetT() != nil && args[1].Typ.Id == expr.Typ.Id && args[1].Typ.Width == expr.Typ.Width
	}
	return false
}
