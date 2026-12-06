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
	"context"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/hashmap/keycodec"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// Cap the bytes in the plan as well as the number of keys. Wider domains
// stay in the executor parameter so planning does not copy the key set.
const maxIvfKeyLiteralBytes = 128 << 10

// Compact VARCHAR domains can still prune entries above the search dispatch
// threshold. Bound sorting and plan work independently of that threshold.
const maxIvfVarcharKeyLiteralRows = 256

func (b *baseBinder) bindIvfExactPkIn(args []tree.Expr, depth int32) (*Expr, error) {
	ctx := b.GetContext()
	internal, _ := ctx.Value(defines.IvfExactSearch{}).(bool)
	if !internal || len(args) != 2 {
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
	in, err := makeIvfSortedPkIn(ctx, proc.Mp(), col, data, 1, keycodec.SmallMembershipKeyRows)
	if err != nil {
		return nil, err
	}
	if in == nil {
		return expr, nil
	}
	return in, nil
}

func makeIvfSortedPkIn(ctx context.Context, mp *mpool.MPool, col *Expr, data []byte, minRows, maxRows int) (*Expr, error) {
	if len(data) > maxIvfKeyLiteralBytes {
		return nil, nil
	}
	typ := makeTypeByPlan2Type(col.Typ)
	var keys vector.Vector
	defer keys.Free(nil)
	if err := keys.UnmarshalBinary(data); err != nil {
		return nil, err
	}
	if keys.IsConst() || keys.Length() < minRows || keys.Length() > maxRows ||
		keys.GetNulls().Any() || keys.GetType().Scale != typ.Scale || !keycodec.SupportsExactRawRuntimeFilterPair(typ, *keys.GetType()) {
		return nil, nil
	}

	// ZoneMap IN search requires sorted vector data. Marshal into owned
	// bytes because the plan (e.g. EXPLAIN) can outlive the parameter vector.
	sorted, err := keys.Dup(mp)
	if err != nil {
		return nil, err
	}
	defer sorted.Free(mp)
	sorted.InplaceSortAndCompact()
	if !sorted.GetSorted() {
		return nil, nil
	}
	data, err = sorted.MarshalBinary()
	if err != nil {
		return nil, err
	}
	return MakeInExpr(ctx, DeepCopyExpr(col), int32(sorted.Length()), data, false), nil
}

// Add the block filter after scan statistics are finalized. The exact row
// predicate keeps its existing scan estimate and execution parallelism.
func (builder *QueryBuilder) addIvfExactPkBlockFilters(nodeID int32) {
	node := builder.qry.Nodes[nodeID]
	for _, child := range node.Children {
		builder.addIvfExactPkBlockFilters(child)
	}
	if node.NodeType != plan.Node_TABLE_SCAN || len(node.BindingTags) != 1 ||
		node.GetTableDef().GetTableType() != catalog.SystemSI_IVFFLAT_TblType_Entries {
		return
	}
	for _, filter := range node.FilterList {
		fn := filter.GetF()
		if fn.GetFunc().GetObjName() != defines.IvfExactPkInName || len(fn.GetArgs()) != 2 {
			continue
		}
		col, param := fn.Args[0], fn.Args[1].GetP()
		ref := col.GetCol()
		if ref == nil || ref.RelPos != node.BindingTags[0] || types.T(col.Typ.Id) != types.T_varchar || param == nil ||
			ref.ColPos < 0 || int(ref.ColPos) >= len(node.TableDef.Cols) ||
			node.TableDef.Cols[ref.ColPos].Name != catalog.SystemSI_IVFFLAT_TblCol_Entries_pk {
			continue
		}
		proc := builder.compCtx.GetProcess()
		if proc.GetPrepareParams() == nil {
			continue
		}
		// These are parser positions, prior to prepare-plan normalization.
		data, err := proc.GetPrepareParamsAt(int(param.Pos) - 1)
		if err != nil {
			continue
		}
		in, err := makeIvfSortedPkIn(builder.GetContext(), proc.Mp(), col, data,
			keycodec.SmallMembershipKeyRows+1, maxIvfVarcharKeyLiteralRows)
		if err == nil && in != nil {
			appendUniqueBlockFilter(node, in, false)
		}
	}
}
