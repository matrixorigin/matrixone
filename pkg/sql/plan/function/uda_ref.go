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

package function

import (
	"context"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// IsBuiltinFunctionName reports whether name, in lower case, is a builtin
// function or operator, of any kind.
func IsBuiltinFunctionName(name string) bool {
	_, ok := getFunctionIdByNameWithoutErr(name)
	return ok
}

// ResolveScalarBuiltin resolves a builtin that a user-defined aggregate
// calls, by its name in lower case, as a call with arguments of args would
// resolve it. ok is false when name is no builtin. Only the scalar
// functions and operators a SQL statement can call qualify: an aggregate,
// a window function or an internal function is refused.
func ResolveScalarBuiltin(ctx context.Context, name string, args []types.Type) (r FuncGetResult, strict bool, ok bool, err error) {
	fid, ok := getFunctionIdByNameWithoutErr(name)
	if !ok {
		return r, false, false, nil
	}
	fn := &allSupportedFunctions[fid]
	switch {
	case fn.isAggregate() || fn.isWindow():
		return r, false, true, moerr.NewInvalidInputf(ctx,
			"%s is an aggregate or window function; a user-defined aggregate calls scalar functions", name)
	case fn.testFlag(plan.Function_INTERNAL) || strings.HasPrefix(name, "__mo_"):
		return r, false, true, moerr.NewInvalidInputf(ctx,
			"%s is an internal function; a user-defined aggregate cannot call it", name)
	}
	r, err = GetFunctionByName(ctx, name, args)
	if err != nil {
		return r, false, true, err
	}
	return r, fn.testFlag(plan.Function_STRICT), true, nil
}

// UdaFunctionName is the aggregate a user-defined aggregate's call binds
// to. Its configuration is the aggregate's definition (plan.UdaDefinition).
const UdaFunctionName = "__mo_uda"
