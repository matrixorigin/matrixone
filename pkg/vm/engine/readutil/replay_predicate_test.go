// Copyright 2022 Matrix Origin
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

package readutil

import (
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestBindReplayInt32(t *testing.T) {
	typ := plan.Type{Id: int32(types.T_int32), Width: 32, Scale: -1}
	c := &plan.ColDef{Name: "id", Seqnum: 7, Typ: typ}
	def := &plan.TableDef{Name: "t", Cols: []*plan.ColDef{c}, Name2ColIndex: map[string]int32{"id": 0}}
	col := &plan.Expr{Typ: typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{Name: "t.id"}}}
	fold := &plan.FoldVal{IsConst: true}
	val := &plan.Expr{Typ: typ, Expr: &plan.Expr_Fold{Fold: fold}}
	f := &plan.Function{Func: &plan.ObjectRef{ObjName: "="}, Args: []*plan.Expr{col, val}}
	expr := &plan.Expr{Typ: plan.Type{Id: int32(types.T_bool)}, Expr: &plan.Expr_F{F: f}}
	for _, v := range []int32{math.MinInt32, 0, math.MaxInt32} {
		fold.Data = types.EncodeInt32(&v)
		pred, ok := bindReplayInt32(expr, def)
		require.True(t, ok)
		require.Equal(t, ReplayInt32Equal{7, "id", v}, pred)
		f.Args[0], f.Args[1] = f.Args[1], f.Args[0]
	}
	reject := func() { t.Helper(); _, ok := bindReplayInt32(expr, def); require.False(t, ok) }
	for _, data := range [][]byte{nil, {}, {1, 2, 3}, {0, 0, 0, 128, 0, 0, 0, 0}} {
		fold.Data = data
		reject()
	}
	fold.Data = []byte{0, 0, 0, 128}
	fold.IsConst = false
	reject()
	fold.IsConst = true
	for _, k := range []types.T{types.T_uint32, types.T_int64, types.T_uint64, types.T_decimal64} {
		val.Typ.Id = int32(k)
		reject()
	}
	val.Typ = typ
	for _, name := range []string{"or", "<=>", "isnull"} {
		f.Func.ObjName = name
		reject()
	}
	f.Func.ObjName = "="
	f.Func.Obj = 1
	reject()
	f.Func.Obj = 0
	f.Args[1] = &plan.Expr{Typ: typ, Expr: &plan.Expr_F{F: &plan.Function{Func: &plan.ObjectRef{ObjName: "cast"}}}}
	reject()
	f.Args[1] = col
	c.Typ.Charset = 1
	reject()
	c.Typ = typ
	c.Seqnum = objectio.SEQNUM_UPPER
	reject()
	c.Seqnum = 7
	c.Name = "other"
	reject()
}
