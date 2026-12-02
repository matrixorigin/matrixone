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

package plan

import (
	"github.com/matrixorigin/matrixone/pkg/common/hashmap/keycodec"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// Cap the bytes in the plan as well as the number of keys. Wider domains
// stay in the executor parameter so planning does not copy the key set.
const maxIvfKeyLiteralBytes = 128 << 10

func (b *baseBinder) bindIvfExactPkIn(args []tree.Expr, depth int32) (*Expr, error) {
	ctx := b.GetContext()
	internal, _ := ctx.Value(defines.IvfExactSearch{}).(bool)
	if !internal || (len(args) != 2 && len(args) != 3) {
		return nil, moerr.NewNotSupported(ctx, defines.IvfExactPkInName)
	}
	param, ok := args[1].(*tree.ParamExpr)
	if !ok {
		return nil, moerr.NewInvalidInput(ctx, "IVF membership requires a bound key vector")
	}
	expr, err := b.bindFuncExprImplByAstExpr(defines.IvfExactPkInName, args, depth)
	if err != nil {
		return nil, err
	}
	// The third argument identifies the source integer type of a serialized
	// exact docfilter. This overload consumes a complete set of any cardinality.
	if len(args) == 3 {
		return expr, nil
	}
	col := expr.GetF().Args[0]
	typ := makeTypeByPlan2Type(col.Typ)
	if !keycodec.SupportsExactRawRuntimeFilter(typ.Oid) {
		return expr, nil
	}
	// Some exact types (e.g. BIT) have no native IN overload. Their
	// membership remains a typed executor predicate.
	if _, err := function.GetFunctionByName(ctx, function.InFunctionName, []types.Type{typ, typ}); err != nil {
		return expr, nil
	}

	proc := b.builder.compCtx.GetProcess()
	if proc.GetPrepareParams() == nil {
		return nil, moerr.NewInvalidInput(ctx, "IVF membership is missing its key vector")
	}
	// The parser numbers parameters from one before prepare-plan normalization.
	data, err := proc.GetPrepareParamsAt(param.Offset - 1)
	if err != nil {
		return nil, err
	}
	if len(data) > maxIvfKeyLiteralBytes {
		return expr, nil
	}
	var keys vector.Vector
	defer keys.Free(proc.Mp())
	if err := keys.UnmarshalBinaryWithCopy(data, proc.Mp()); err != nil {
		return nil, err
	}
	if keys.IsConst() || keys.Length() == 0 || keys.Length() > keycodec.SmallMembershipKeyRows ||
		keys.GetNulls().Any() || keys.GetType().Scale != typ.Scale || !keycodec.SupportsExactRawRuntimeFilterPair(typ, *keys.GetType()) {
		return expr, nil
	}

	// ZoneMap IN search requires sorted vector data. Marshal into owned
	// bytes because the plan (e.g. EXPLAIN) can outlive the parameter vector.
	keys.InplaceSortAndCompact()
	if !keys.GetSorted() {
		return expr, nil
	}
	data, err = keys.MarshalBinary()
	if err != nil {
		return nil, err
	}
	return MakeInExpr(ctx, col, int32(keys.Length()), data, false), nil
}
