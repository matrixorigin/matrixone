// Copyright 2022 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestQualifiedColumnCorrelationScope(t *testing.T) {
	for _, depth := range []int32{1, 2} {
		t.Run(string(rune('0'+depth)), func(t *testing.T) {
			outer := NewBindContext(nil, nil)
			outer.bindingByTable["records"] = &Binding{tag: 11, db: "main", table: "records", types: []*pb.Type{{Id: int32(types.T_float64)}}, colIdByName: map[string]int32{"id": 0}}
			outer.binder = NewWhereBinder(nil, outer)
			parent := outer
			if depth == 2 {
				parent = NewBindContext(nil, outer)
				parent.bindingByTable["records"] = &Binding{tag: 33, db: "middle", table: "records", types: []*pb.Type{{Id: int32(types.T_int32)}}, colIdByName: map[string]int32{"id": 0}}
				parent.binder = NewWhereBinder(nil, parent)
				parent.groupTag = 333
				parent.groupByAst["records.id"] = 0
				parent.groups = []*pb.Expr{GetColExpr(pb.Type{Id: int32(types.T_int32)}, 33, 0)}
			}
			inner := NewBindContext(nil, parent)
			inner.bindingByTable["records"] = &Binding{tag: 22, db: "stage", table: "records", types: []*pb.Type{{Id: int32(types.T_int32)}}, colIdByName: map[string]int32{"id": 0}}
			binder := NewWhereBinder(nil, inner)
			inner.binder = binder
			name := func(db string) *tree.UnresolvedName {
				return tree.NewUnresolvedName(tree.NewCStr(db, 1), tree.NewCStr("records", 1), tree.NewCStr("id", 1))
			}
			bound, err := binder.BindColRef(name("main"), 0, false)
			require.NoError(t, err)
			require.NotNil(t, bound.GetCorr())
			require.Equal(t, int32(11), bound.GetCorr().RelPos)
			require.Equal(t, depth, bound.GetCorr().Depth)
			require.True(t, inner.isCorrelated)
			typ, ok := binder.numericColumnType(name("main"))
			require.True(t, ok)
			require.Equal(t, int32(types.T_float64), typ.Id)
			local, err := binder.BindColRef(name("stage"), 0, false)
			require.NoError(t, err)
			require.Equal(t, int32(22), local.GetCol().RelPos)
			shadow, err := binder.BindColRef(tree.NewUnresolvedName(tree.NewCStr("records", 1), tree.NewCStr("id", 1)), 0, false)
			require.NoError(t, err)
			require.Equal(t, int32(22), shadow.GetCol().RelPos)
			_, err = binder.BindColRef(name("missing"), 0, false)
			require.Error(t, err)
		})
	}
}

func TestQualifiedTableBindingNamespaces(t *testing.T) {
	for _, tc := range []struct {
		name, bindingDB, refDB string
		lower                  int64
		match                  bool
	}{
		{"unqualified", "stage", "", 0, true},
		{"same database", "stage", "stage", 0, true},
		{"other database", "stage", "main", 0, false},
		{"case sensitive", "Stage", "stage", 0, false},
		{"case insensitive", "Stage", "stage", 1, true},
		{"system database", "information_schema", "INFORMATION_SCHEMA", 0, true},
		{"schema-less unqualified", "", "", 1, true},
		{"schema-less qualified", "", "main", 1, false},
		{"malformed identifier", "St\xffge", "st\xffge", 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := NewBindContext(nil, nil)
			ctx.lower = tc.lower
			binding := &Binding{db: tc.bindingDB, table: "r"}
			ctx.bindingByTable["r"] = binding
			if tc.bindingDB == "" {
				require.Same(t, binding, (&baseBinder{}).resolveTableBinding(ctx, tc.refDB, "r"))
			}
			if tc.match {
				require.Same(t, binding, ctx.resolveTableBinding(tree.NewCStr(tc.refDB, tc.lower).Compare(), "r"))
			} else {
				require.Nil(t, ctx.resolveTableBinding(tree.NewCStr(tc.refDB, tc.lower).Compare(), "r"))
			}
		})
	}
}
