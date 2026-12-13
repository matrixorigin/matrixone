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

package plan

import (
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// BuiltinFunctionID returns the builtin function id of a bound call, with
// DISTINCT and the overload stripped. ok is false for anything that is not a
// builtin call: a nil function or a routine (user-defined) call.
//
// Rules about one builtin, such as "this is SUM" or "this is COUNT(*)", test
// the id and never ObjName, so a user-defined function or aggregate can never
// be mistaken for a builtin.
func BuiltinFunctionID(fn *plan.Function) (fid int32, ok bool) {
	if fn == nil || fn.Func == nil || fn.RoutineCall != nil {
		return 0, false
	}
	fid, _ = function.DecodeOverloadID(int64(uint64(fn.Func.Obj) & function.DistinctMask))
	return fid, true
}

// IsBuiltinFunction reports whether fn is a call of one of the builtin ids.
func IsBuiltinFunction(fn *plan.Function, ids ...int32) bool {
	fid, ok := BuiltinFunctionID(fn)
	if !ok {
		return false
	}
	for _, id := range ids {
		if fid == id {
			return true
		}
	}
	return false
}
