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

package function

import (
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// ConstraintKeyInput returns the stored expression beneath the planner's
// comparison key. Only this function folds the signs of packed floats.
func ConstraintKeyInput(e *plan.Expr) *plan.Expr {
	f := e.GetF()
	if f == nil || f.Func == nil || len(f.Args) != 1 {
		return nil
	}
	if id, _ := DecodeOverloadID(f.Func.Obj); id != CONSTRAINT_KEY {
		return nil
	}
	return f.Args[0]
}

// SerializedFloatColumn recognizes only a one-column physical identity or
// its signed-zero-normalized counterpart. Either equality implies membership
// in the original column's float filter when both zero signs are included.
func SerializedFloatColumn(e *plan.Expr) *plan.Expr {
	f := e.GetF()
	if f == nil || f.Func == nil || len(f.Args) != 1 {
		return nil
	}
	if id, _ := DecodeOverloadID(f.Func.Obj); id != SERIAL {
		return nil
	}
	col := f.Args[0]
	if raw := ConstraintKeyInput(col); raw != nil {
		col = raw
	}
	if col.GetCol() == nil || col.GetCol().ColPos < 0 || !types.T(col.Typ.Id).IsFloat() {
		return nil
	}
	return col
}

type opSerial struct {
	packer *types.Packer
	funcs  []func(v *vector.Vector, idx int, ps *types.Packer)
}

func newOpSerial() *opSerial {
	return &opSerial{
		packer: types.NewPacker(),
	}
}

func (op *opSerial) Close() error {
	op.packer.Close()
	return nil
}

func (op *opSerial) Reset() error {
	op.packer.Reset()
	return nil
}

func (op *opSerial) RetainedBytes() uint64 {
	if op == nil {
		return 0
	}
	return op.packer.Allocated()
}

func constraintKeyType(t []types.Type) types.Type { return t[0] }

func floatConstraintKey[T float32 | float64](args []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, sel *FunctionSelectList) error {
	return opUnaryFixedToFixed(args, result, proc, length, func(v T) T {
		if v == 0 {
			return 0
		}
		return v
	}, sel)
}

func tupleConstraintKey(args []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, sel *FunctionSelectList) error {
	return opUnaryBytesToBytesWithErrorCheck(args, result, proc, length, types.ConstraintTupleKey, sel)
}
