// Copyright 2021 - 2022 Matrix Origin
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

package function

import (
	"runtime"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/xcall"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// The l2 distance kernels of the XCall SDK, by the symbol's name without its
// XCall_ prefix. See docs/sql/xcall-sdk.md.
const (
	XCALL_L2DISTANCE_F32    = "l2distance_f32"
	XCALL_L2DISTANCE_F64    = "l2distance_f64"
	XCALL_L2DISTANCE_SQ_F32 = "l2distance_sq_f32"
	XCALL_L2DISTANCE_SQ_F64 = "l2distance_sq_f64"
)

// XCallFunction runs one XCall SDK kernel as a strict, float64-result
// builtin, through an instance of the native runtime (xcall.Native). The
// instance owns the output vector; Free releases it.
type XCallFunction struct {
	name string
	nat  xcall.Native
	// bound is set once the kernel is looked up for the session's cl_runtime.
	bound bool
	in    []xcall.Vector
	views []vector.NativeView
	out   []xcall.Vector
	// view is the read-only vector Output returns over out[0].
	view vector.Vector
}

var _ CallableOp = (*XCallFunction)(nil)

func newXCallFunction(name string) *XCallFunction {
	return &XCallFunction{name: name}
}

// newXCallOp is an overload's newCallableOp for an XCall kernel.
func newXCallOp(name string) func() CallableOp {
	return func() CallableOp { return newXCallFunction(name) }
}

func (f *XCallFunction) bind(proc *process.Process) error {
	if f.bound {
		return nil
	}
	rt := "C"
	val, err := proc.GetResolveVariableFunc()("cl_runtime", true, false)
	if err == nil && val != nil {
		s, ok := val.(string)
		if !ok {
			return moerr.NewInternalErrorNoCtx("cl_runtime must be string")
		}
		rt = s
	}
	fn, err := xcall.Lookup(f.name, rt)
	if err != nil {
		return err
	}
	f.nat.SetFunc(fn)
	f.bound = true
	return nil
}

// Reset ends the statement: the kernel's instance is closed, and the next
// execution, which may run under another cl_runtime, binds again. The output
// buffers are kept for reuse.
func (f *XCallFunction) Reset() error {
	f.nat.Reset()
	f.view = vector.Vector{}
	f.bound = false
	return nil
}

// Free closes the instance and returns the output buffers.
func (f *XCallFunction) Free() error {
	f.view = vector.Vector{}
	f.nat.Free()
	return nil
}

// Strict: the kernels return NULL for a row with a NULL argument.
func (f *XCallFunction) Strict() bool { return true }

func (f *XCallFunction) RetainedBytes() uint64 {
	return f.nat.RetainedBytes()
}

// call runs the kernel over every row of ivecs into out[0].
func (f *XCallFunction) call(ivecs []*vector.Vector, proc *process.Process, length int) error {
	if err := f.bind(proc); err != nil {
		return err
	}
	if f.in == nil {
		f.in = make([]xcall.Vector, len(ivecs))
		f.views = make([]vector.NativeView, len(ivecs))
		f.out = make([]xcall.Vector, 1)
	}
	for i, v := range ivecs {
		f.views[i] = f.in[i].SetInput(v)
	}
	f.out[0].SetOutput(types.T_float64.ToType(), length)
	err := f.nat.Call(proc.Ctx, f.in, f.out)
	runtime.KeepAlive(ivecs)
	clear(f.views)
	if err != nil {
		return err
	}
	if f.out[0].Float64s(length) == nil {
		return moerr.NewInternalErrorNoCtxf("xcall %s: output has fewer than %d rows", f.name, length)
	}
	return nil
}

// Output evaluates every row and returns the kernel's output itself, as a
// read-only vector valid until the next call, Reset or Free. The kernel
// computes the NULLs, a constant NULL argument included.
func (f *XCallFunction) Output(ivecs []*vector.Vector, proc *process.Process, length int) (*vector.Vector, error) {
	if err := f.call(ivecs, proc, length); err != nil {
		return nil, err
	}
	words, nbits := f.out[0].NullWords()
	if err := vector.ReferenceInto(&f.view, types.T_float64.ToType(), length,
		f.out[0].DataBytes(), nil, words, nbits); err != nil {
		return nil, err
	}
	// The C kernels accumulate in double and report success whatever comes out, so a result the
	// Go l2_distance rejects can reach SQL through the _xc overload. Enforce the same contract
	// where the values cross back into Go, as the usearch and cuVS boundaries do.
	if err := checkXCallDistanceDomain(f.name, &f.view, length); err != nil {
		return nil, err
	}
	return &f.view, nil
}

// Eval evaluates the kernel over one batch into result, copying the output:
// the executor uses it to fold constants and for partial selections.
func (f *XCallFunction) Eval(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	rs := vector.MustFunctionResult[float64](result)
	if err := f.call(ivecs, proc, length); err != nil {
		return err
	}
	resultVec := rs.GetResultVector()
	vals := vector.MustFixedColNoTypeCheck[float64](resultVec)
	if len(vals) < length {
		return moerr.NewInternalErrorNoCtxf("xcall %s: result has %d rows, want %d", f.name, len(vals), length)
	}
	copy(vals[:length], f.out[0].Float64s(length))
	if f.out[0].HasNulls() {
		for i := 0; i < length; i++ {
			if f.out[0].IsNull(i) {
				rs.AddNullAt(uint64(i))
			}
		}
	}
	return checkXCallDistanceDomain(f.name, resultVec, length)
}

// checkXCallDistanceDomain rejects an XCall distance that left the domain its scalar counterpart
// holds to.
//
// That domain is not the same for all four overloads. l2_distance is a float32-domain value for
// every base type, including vecf64, so arrayL2Distance rounds through float32 before checking:
// a float64 1e40 is finite but float32(1e40) is +Inf, and the scalar errors on it. The same is true
// of l2_distance_sq on a float32 base, whose square is accumulated in float32. l2_distance_sq on
// vecf64 is the one exception -- it returns the raw float64 square by design, as IVF's squared
// intermediate -- so its domain is float64.
func checkXCallDistanceDomain(name string, resultVec *vector.Vector, length int) error {
	var narrowToF32 bool
	switch name {
	case XCALL_L2DISTANCE_F32, XCALL_L2DISTANCE_F64, XCALL_L2DISTANCE_SQ_F32:
		narrowToF32 = true
	case XCALL_L2DISTANCE_SQ_F64:
		narrowToF32 = false
	default:
		return nil
	}
	vals := vector.MustFixedColNoTypeCheck[float64](resultVec)
	if len(vals) > length {
		vals = vals[:length]
	}
	nsp := resultVec.GetNulls()
	for i := range vals {
		if nsp != nil && nsp.Contains(uint64(i)) {
			continue
		}
		d := vals[i]
		if narrowToF32 {
			d = metric.RoundDistanceToElemDomain(d)
		}
		if d-d != 0 {
			return moerr.NewInternalErrorNoCtx(
				"l2 distance: vector magnitude is too large, the result overflows the element domain")
		}
	}
	return nil
}
