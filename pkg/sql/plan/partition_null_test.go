// Copyright 2021-2024 Matrix Origin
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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestPartitionNullRouting(t *testing.T) {
	ctx := t.Context()
	binder := newTestPartitionBinder()
	proc := binder.builder.compCtx.GetProcess()
	defer proc.Free()
	b := batch.NewWithSize(1)
	defer b.Clean(proc.Mp())
	b.Vecs[0] = vector.NewVec(types.T_int32.ToType())
	for i, value := range []int32{0, -1, 0, 1, 12} {
		require.NoError(t, vector.AppendFixed(b.Vecs[0], value, i == 0, proc.Mp()))
	}
	b.SetRowCount(5)

	check := func(t *testing.T, e *plan.Expr, want []int) {
		t.Helper()
		require.Equal(t, []int32{0}, PartitionColumnPositions(e))
		v, free, err := colexec.GetReadonlyResultFromExpression(proc, e, []*batch.Batch{b})
		require.NoError(t, err)
		defer free()
		col := vector.GenerateFunctionFixedTypeParameter[bool](v)
		var got []int
		for i := range b.RowCount() {
			if match, null := col.GetValue(uint64(i)); match && !null {
				got = append(got, i)
			}
		}
		require.Equal(t, want, got)
	}
	defs := func(ddl string) []*plan.PartitionDef {
		t.Helper()
		stmt, err := mysql.ParseOne(ctx, "create table t(a int) partition by "+ddl, 1)
		require.NoError(t, err)
		defer stmt.Free()
		d, err := binder.buildPartitionDefs(ctx, stmt.(*tree.CreateTable).PartitionOption)
		require.NoError(t, err)
		return d.PartitionDefs
	}
	list := defs("list(a) (partition p0 values in(11,12),partition p1 values in(NULL,1))")
	check(t, list[0].Def, []int{4})
	check(t, list[1].Def, []int{0, 3})
	onlyNull := defs("list columns(a) (partition p0 values in(NULL))")
	check(t, onlyNull[0].Def, []int{0})
	r := defs("range(a) (partition x1 values less than(0),partition x2 values less than(10),partition x3 values less than maxvalue)")
	check(t, r[0].Def, []int{0, 1})
	check(t, r[1].Def, []int{2, 3})
	check(t, r[2].Def, []int{4})
	all := defs("range columns(a) (partition p0 values less than(maxvalue))")
	check(t, all[0].Def, []int{0, 1, 2, 3, 4})

	// Persisted layouts before the fix, plus survivors after dropping bounds.
	key := tree.NewUnresolvedColName("a")
	null := tree.NewNumVal("", "", false, tree.P_null)
	for _, tc := range []struct {
		name   string
		method partition.PartitionMethod
		prev   *plan.Expr
		old    *plan.Expr
		want   []int
	}{
		{"original first range", partition.PartitionMethod_Range, nil, r[0].Def.GetF().Args[1], []int{0, 1}},
		{"drop first", partition.PartitionMethod_Range, nil, r[1].Def, []int{0, 1, 2, 3}},
		{"drop middle", partition.PartitionMethod_Range, r[0].Def, r[2].Def, []int{2, 3, 4}},
		{"remaining max", partition.PartitionMethod_Range, nil, r[2].Def, []int{0, 1, 2, 3, 4}},
		{"legacy list", partition.PartitionMethod_List, nil, nil, []int{0, 3}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.old == nil {
				var err error
				tc.old, err = binder.BindExpr(tree.NewComparisonExpr(tree.IN, key, tree.NewTuple(tree.Exprs{null, tree.NewNumVal[int64](1, "1", false, tree.P_int64)})), 0, false)
				require.NoError(t, err)
			}
			before, err := tc.old.Marshal()
			require.NoError(t, err)
			restored, err := RestorePartitionPredicate(ctx, tc.method, tc.prev, tc.old)
			require.NoError(t, err)
			check(t, restored, tc.want)
			after, err := tc.old.Marshal()
			require.NoError(t, err)
			require.Equal(t, before, after)
			again, err := RestorePartitionPredicate(ctx, tc.method, tc.prev, restored)
			require.NoError(t, err)
			require.Same(t, restored, again)
		})
	}
}

func TestPartitionListDuplicateNull(t *testing.T) {
	ctx := t.Context()
	binder := newTestPartitionBinder()
	defer binder.builder.compCtx.GetProcess().Free()
	for _, parts := range []string{
		"partition p0 values in(NULL,1,NULL)",
		"partition p0 values in(1,NULL), partition p1 values in(NULL,2)",
	} {
		stmt, err := mysql.ParseOne(ctx, "create table t(a int) partition by list(a) ("+parts+")", 1)
		require.NoError(t, err)
		_, err = binder.buildPartitionDefs(ctx, stmt.(*tree.CreateTable).PartitionOption)
		stmt.Free()
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrMultipleDefConstInListPart), "%v", err)
	}
}

func TestPartitionAddValidatesLiveList(t *testing.T) {
	mock := NewMockOptimizer(false)
	ctx := mock.CurrentContext()
	defer ctx.GetProcess().Free()
	ctx.GetProcess().Base.PartitionService = &partitionMetadataTestService{meta: partition.PartitionMetadata{
		Method: partition.PartitionMethod_List, Description: "list (a)",
		Partitions: []partition.Partition{{Name: "select", ExprStr: "values in (NULL,2)"}},
	}}
	// The original partition was dropped, then a new one was added.
	tbl := newTestTableDef(42, []string{"a"}, []types.T{types.T_int32})
	tbl.Name = "t"
	tbl.Createsql = "create table t(a int) partition by list(a) (partition original values in(1))"
	for _, value := range []string{"1", "NULL", "2"} {
		stmt, err := mysql.ParseOne(t.Context(), "alter table t add partition (partition another values in("+value+"))", 1)
		require.NoError(t, err)
		clause := stmt.(*tree.AlterTable).PartitionOption.(*tree.AlterPartitionAddPartitionClause)
		defs, err := constructAddedPartitionDefs(ctx, tbl, clause)
		stmt.Free()
		if value == "1" {
			require.NoError(t, err)
			require.Len(t, defs, 1)
		} else {
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrMultipleDefConstInListPart), "%v", err)
		}
	}
}
