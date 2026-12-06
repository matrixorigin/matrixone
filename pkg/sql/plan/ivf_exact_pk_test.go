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
	"fmt"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestBindIvfExactVarcharMembershipPruning(t *testing.T) {
	for _, tc := range []struct {
		name    string
		rows    int
		width   int
		rowIN   bool
		blockIN bool
	}{
		{"small", 100, 32, true, false},
		{"compact over 100", 101, 32, false, true},
		{"at row cap", 256, 32, false, true},
		{"over row cap", 257, 32, false, false},
		{"over byte cap", 132, 1021, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			compiler := &fixedProcessCompilerContext{MockCompilerContext: NewMockCompilerContext(true), proc: proc}
			builder := NewQueryBuilder(pb.Query_SELECT, compiler, true, true)
			bindCtx := NewBindContext(builder, nil)
			colType := Type{Id: int32(types.T_varchar), Width: 1024, NotNullable: true}
			const pkName = catalog.SystemSI_IVFFLAT_TblCol_Entries_pk
			node := &Node{
				NodeType: pb.Node_TABLE_SCAN, BindingTags: []int32{builder.genNewBindTag()},
				TableDef: &TableDef{Name: "entries", TableType: catalog.SystemSI_IVFFLAT_TblType_Entries,
					Cols: []*ColDef{{Name: pkName, Typ: colType}}},
			}
			scanID := builder.appendNode(node, bindCtx)
			require.NoError(t, builder.addBinding(scanID, tree.AliasClause{}, bindCtx))
			binder := NewWhereBinder(builder, bindCtx)
			binder.sysCtx = context.WithValue(proc.Ctx, defines.IvfExactSearch{}, true)

			keyAt := func(i int) string {
				return fmt.Sprintf("%04d", i) + strings.Repeat("x", tc.width-4)
			}
			keys := vector.NewVec(types.T_varchar.ToType())
			defer keys.Free(proc.Mp())
			for i := tc.rows; i > 0; i-- {
				require.NoError(t, vector.AppendBytes(keys, []byte(keyAt(i)), false, proc.Mp()))
			}
			encoded, err := keys.MarshalBinary()
			require.NoError(t, err)
			params := vector.NewVec(types.T_varchar.ToType())
			defer params.Free(proc.Mp())
			require.NoError(t, vector.AppendBytes(params, encoded, false, proc.Mp()))
			proc.SetPrepareParams(params)

			expr, err := binder.bindIvfExactPkIn([]tree.Expr{
				tree.NewUnresolvedName(tree.NewCStr(pkName, 1)), &tree.ParamExpr{Offset: 1},
			}, 0)
			require.NoError(t, err)
			node.FilterList = []*Expr{expr}
			builder.addIvfExactPkBlockFilters(scanID)
			if !tc.rowIN {
				require.Equal(t, defines.IvfExactPkInName, expr.GetF().GetFunc().GetObjName())
			}
			var in *Expr
			if tc.blockIN {
				require.Len(t, node.BlockFilterList, 1)
				in = node.BlockFilterList[0]
			} else {
				require.Empty(t, node.BlockFilterList)
				if !tc.rowIN {
					return
				}
				in = expr
			}
			require.Equal(t, function.InFunctionName, in.GetF().GetFunc().GetObjName())
			literal := in.GetF().Args[1].GetVec()
			require.NotNil(t, literal)
			require.EqualValues(t, tc.rows, literal.Len)
			var sorted vector.Vector
			defer sorted.Free(nil)
			require.NoError(t, sorted.UnmarshalBinary(literal.Data))
			require.True(t, sorted.GetSorted())
			for i := 0; i < sorted.Length(); i++ {
				require.Equal(t, keyAt(i+1), string(sorted.GetBytesAt(i)))
			}
			retained, err := proc.GetPrepareParamsAt(0)
			require.NoError(t, err)
			require.Equal(t, encoded, retained)
		})
	}
}
