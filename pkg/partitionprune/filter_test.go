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

package partitionprune

import (
	"context"
	"reflect"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestPartitionColumnUsesExplicitDottedQualifier(t *testing.T) {
	for _, name := range []string{"a", "a.b"} {
		col := &plan.ColRef{Name: "x.y." + name, TblName: "x.y", ColPos: 1}
		require.True(t, matchesPartitionColumn(col, 0, newTestRangeExpr(name, 1)))
		require.False(t, matchesPartitionColumn(col, 1, newTestRangeExpr("other", 1)))
	}
}

func TestRangeFilterFoldedConstant(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	proc := process.NewTopProcess(context.Background(), mp, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	t.Cleanup(func() { proc.Free(); require.Zero(t, mp.CurrNB()) })
	metadata := namedRangePartitionMetadata("a")
	for _, value := range []int64{0, 1, 2} {
		literal := makeNamedEqualExpr(1, "t.a", value)
		folded := makeNamedEqualExpr(1, "t.a", value)
		folded.GetF().Args[1].Expr = &plan.Expr_Fold{Fold: &plan.FoldVal{
			IsConst: true, Data: types.EncodeInt64(&value),
		}}
		before, err := folded.Marshal()
		require.NoError(t, err)
		stored, err := metadata.Marshal()
		require.NoError(t, err)
		for repeat := 0; repeat < 2; repeat++ {
			got, err := Filter(proc, []*plan.Expr{folded}, metadata)
			require.NoError(t, err)
			require.Equal(t, []int{int(value)}, got)
			control, err := Filter(proc, []*plan.Expr{literal}, metadata)
			require.NoError(t, err)
			require.Equal(t, control, got)
			after, err := folded.Marshal()
			require.NoError(t, err)
			require.Equal(t, before, after, "块过滤仍需要原 Fold 表达式")
			after, err = metadata.Marshal()
			require.NoError(t, err)
			require.Equal(t, stored, after, "不能修改共享分区表达式")
		}
	}
}

func TestUnrepresentableFoldDoesNotPrunePartitions(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	proc := process.NewTopProcess(context.Background(), mp, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	t.Cleanup(func() { proc.Free(); require.Zero(t, mp.CurrNB()) })
	methods := []struct {
		name     string
		metadata partition.PartitionMetadata
	}{
		{"range", namedRangePartitionMetadata("a")},
		{"hash", partition.PartitionMetadata{Method: partition.PartitionMethod_Hash, Partitions: []partition.Partition{
			{Position: 0, Expr: newTestHashExpr("a", 0)}, {Position: 1, Expr: newTestHashExpr("a", 1)}, {Position: 2, Expr: newTestHashExpr("a", 2)},
		}}},
		{"list", partition.PartitionMetadata{Method: partition.PartitionMethod_List, Partitions: []partition.Partition{
			{Position: 0, Expr: newTestValuesInExpr("a")}, {Position: 1, Expr: newTestValuesInExpr("a")}, {Position: 2, Expr: newTestValuesInExpr("a")},
		}}},
	}
	for _, method := range methods {
		for _, bound := range []struct {
			name string
			typ  types.T
			data []byte
		}{
			{"null", types.T_int64, nil},
			{"empty string", types.T_varchar, []byte{}},
			{"unsupported type", types.T_time, types.EncodeInt64(new(int64))},
		} {
			t.Run(method.name+"/"+bound.name, func(t *testing.T) {
				filter := makeNamedEqualExpr(0, "a", 1)
				filter.GetF().Args[1] = &plan.Expr{Typ: plan.Type{Id: int32(bound.typ)}, Expr: &plan.Expr_Fold{Fold: &plan.FoldVal{IsConst: true, Data: bound.data}}}
				before := plan2.DeepCopyExpr(filter)
				beforeBytes, err := filter.Marshal()
				require.NoError(t, err)
				metadataBytes, err := method.metadata.Marshal()
				require.NoError(t, err)
				got, err := Filter(proc, []*plan.Expr{filter}, method.metadata)
				require.NoError(t, err)
				require.Equal(t, []int{0, 1, 2}, got)
				require.Equal(t, before, filter)
				afterBytes, err := filter.Marshal()
				require.NoError(t, err)
				require.Equal(t, beforeBytes, afterBytes)
				afterMetadata, err := method.metadata.Marshal()
				require.NoError(t, err)
				require.Equal(t, metadataBytes, afterMetadata)
			})
		}
	}
}

func TestUnrepresentableFoldInORDoesNotPrune(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	proc := process.NewTopProcess(context.Background(), mp, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	t.Cleanup(func() { proc.Free(); require.Zero(t, mp.CurrNB()) })
	unknown := makeNamedEqualExpr(0, "a", 1)
	unknown.GetF().Args[1].Expr = &plan.Expr_Fold{Fold: &plan.FoldVal{IsConst: true}}
	filter := makeOrExpr(makeNamedEqualExpr(0, "a", 1), unknown)
	got, err := Filter(proc, []*plan.Expr{filter}, namedRangePartitionMetadata("a"))
	require.NoError(t, err)
	require.Equal(t, []int{0, 1, 2}, got)
}

func TestRangeFoldNormalizationDoesNotMutateFilter(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	proc := process.NewTopProcess(context.Background(), mp, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	t.Cleanup(func() { proc.Free(); require.Zero(t, mp.CurrNB()) })
	filter := makeNamedEqualExpr(0, "a", 1)
	one := int64(1)
	filter.GetF().Args[1] = &plan.Expr{Typ: plan.Type{Id: int32(types.T_int64)}, Expr: &plan.Expr_F{F: &plan.Function{
		Func: &plan.ObjectRef{ObjName: "+"},
		Args: []*plan.Expr{
			{Typ: plan.Type{Id: int32(types.T_int64)}, Expr: &plan.Expr_Fold{Fold: &plan.FoldVal{IsConst: true, Data: types.EncodeInt64(&one)}}},
			{Typ: plan.Type{Id: int32(types.T_int64)}, Expr: &plan.Expr_Fold{Fold: &plan.FoldVal{IsConst: true}}},
		},
	}}}
	before := plan2.DeepCopyExpr(filter)
	got, err := Filter(proc, []*plan.Expr{filter}, namedRangePartitionMetadata("a"))
	require.NoError(t, err)
	require.Equal(t, []int{0, 1, 2}, got)
	require.Equal(t, before, filter)
}

func TestFoldNormalizationAmbiguousAndMalformedData(t *testing.T) {
	empty := &plan.Expr{Typ: plan.Type{Id: int32(types.T_varchar)}, Expr: &plan.Expr_Fold{Fold: &plan.FoldVal{IsConst: true, Data: []byte{}}}}
	encoded, err := empty.Marshal()
	require.NoError(t, err)
	roundTripped := new(plan.Expr)
	require.NoError(t, roundTripped.Unmarshal(encoded))
	got, err := ConvertFoldExprToNormal(roundTripped)
	require.NoError(t, err)
	require.Nil(t, got, "serialized empty data cannot distinguish an empty string from NULL")

	invalidVector := &plan.Expr{Typ: plan.Type{Id: int32(types.T_int64)}, Expr: &plan.Expr_Fold{Fold: &plan.FoldVal{Data: []byte{1}}}}
	_, err = ConvertFoldExprToNormal(invalidVector)
	require.Error(t, err, "malformed vectors must still report an error")
}

func TestLinearPartitionFilterMatchesHashAndKey(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	proc := process.NewTopProcess(t.Context(), mp, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	t.Cleanup(func() { proc.Free(); require.Zero(t, mp.CurrNB()) })
	filter := makeNamedEqualExpr(0, "a", 1)
	partitions := make([]partition.Partition, 0, 3)
	for i := range uint64(3) {
		partitions = append(partitions, partition.Partition{Position: uint32(i), Expr: newTestHashExpr("a", i)})
	}
	for _, method := range []partition.PartitionMethod{
		partition.PartitionMethod_Hash, partition.PartitionMethod_Key,
		partition.PartitionMethod_LinearHash, partition.PartitionMethod_LinearKey,
	} {
		empty, err := Filter(proc, []*plan.Expr{filter}, partition.PartitionMetadata{Method: method})
		require.NoError(t, err)
		require.Empty(t, empty)
		got, err := Filter(proc, []*plan.Expr{filter}, partition.PartitionMetadata{Method: method, Partitions: partitions})
		require.NoError(t, err)
		require.Equal(t, []int{1}, got, method)
	}
}

func TestPartitionColumnRemapRepeatedOperands(t *testing.T) {
	col := func(pos int32) *plan.Expr { return makeEqualExpr(pos, 0).GetF().Args[0] }
	expr := &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Args: []*plan.Expr{col(0), col(1), col(0)}}}}
	require.NoError(t, bindPartitionSlots(expr, map[int32]int{0: 3, 1: 1}, 4))
	for i, want := range []int32{3, 1, 3} {
		require.Equal(t, want, expr.GetF().Args[i].GetCol().ColPos)
	}
}

func TestPartitionEqualityWithBoundExpressions(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	proc := process.NewTopProcess(t.Context(), mp, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	t.Cleanup(func() { proc.Free(); require.Zero(t, mp.CurrNB()) })

	for _, tc := range []struct {
		method partition.PartitionMethod
		clause string
		mixed  bool
	}{
		{partition.PartitionMethod_LinearHash, "linear hash(a+a)", false},
		{partition.PartitionMethod_Hash, "hash(a+a)", false},
		{partition.PartitionMethod_Hash, "hash(a+(a*a))", false},
		{partition.PartitionMethod_LinearHash, "linear hash((a+a)*a)", false},
		{partition.PartitionMethod_Key, "key(a)", false},
		{partition.PartitionMethod_LinearKey, "linear key(a)", false},
		{partition.PartitionMethod_Hash, "hash(a+b)", true},
		{partition.PartitionMethod_LinearHash, "linear hash(a+(b*a))", true},
	} {
		t.Run(tc.clause, func(t *testing.T) {
			stmt, err := mysql.ParseOne(t.Context(), "create table t(a bigint, b bigint) partition by "+tc.clause+" partitions 3", 1)
			require.NoError(t, err)
			defer stmt.Free()
			built, err := plan2.BuildPlan(plan2.NewMockOptimizer(false).CurrentContext(), stmt, false)
			require.NoError(t, err)
			defs := built.GetDdl().GetCreateTable().GetTableDef().Partition.PartitionDefs
			require.Len(t, defs, 3)
			meta := partition.PartitionMetadata{Method: tc.method}
			for i, def := range defs {
				meta.Partitions = append(meta.Partitions, partition.Partition{Position: uint32(i), Expr: def.Def})
			}
			before, err := meta.Marshal()
			require.NoError(t, err)
			check := func(predicate *plan.Expr, want []int) {
				t.Helper()
				filter, err := predicate.Marshal()
				require.NoError(t, err)
				got, err := Filter(proc, []*plan.Expr{predicate}, meta)
				require.NoError(t, err)
				require.ElementsMatch(t, want, got)
				after, err := predicate.Marshal()
				require.NoError(t, err)
				require.Equal(t, filter, after)
				after, err = meta.Marshal()
				require.NoError(t, err)
				require.Equal(t, before, after)
			}
			all := []int{0, 1, 2}
			eq := makeNamedEqualExpr(0, "a", 7)
			if tc.mixed {
				check(eq, all)
				check(makeEqualExpr(0, 7), all)
				check(makeAndExpr(eq, makeNamedEqualExpr(1, "b", 4)), all)
				return
			}

			// Compare pruning with the original predicate on a real row.
			row := batch.NewWithSize(1)
			defer row.Clean(mp)
			row.Vecs[0], err = vector.NewConstFixed(types.T_int64.ToType(), int64(7), 1, mp)
			require.NoError(t, err)
			row.SetRowCount(1)
			var want []int
			for i, pt := range meta.Partitions {
				out, err := PrunePartitionByExpr(proc, row, pt, -1)
				require.NoError(t, err)
				if out.RowCount() != 0 {
					want = append(want, i)
				}
				out.Clean(mp)
			}
			require.Len(t, want, 1)
			check(eq, want)
			check(makeEqualExpr(0, 7), want)
			check(makeAndExpr(eq, makeOrExpr(eq, makeNamedEqualExpr(0, "a", 9))), want)
			dependent := makeNamedEqualExpr(0, "a", 7)
			dependent.GetF().Args[1] = makeNamedEqualExpr(1, "b", 7).GetF().Args[0]
			check(dependent, all)
			check(makeOrExpr(eq, dependent), all)
			check(makeAndExpr(eq, dependent), all)
			badCast := makeNamedEqualExpr(0, "a", 7)
			badCast.GetF().Args[1] = &plan.Expr{Typ: plan.Type{Id: int32(types.T_varchar)}, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Sval{Sval: "bad"}}}}
			check(badCast, all)
		})
	}
}

func TestFilter(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	proc := process.NewTopProcess(
		context.Background(),
		mp,
		nil, // no txn client
		nil, // no txn operator
		nil, // no file service
		nil, // no lock service
		nil, // no query client
		nil, // no hakeeper
		nil, // no udf service
		nil, // no auto increase
		nil,
	)
	defer proc.Free()

	tests := []struct {
		name     string
		filters  []*plan.Expr
		metadata partition.PartitionMetadata
		want     []int
		wantErr  bool
	}{
		{
			name:     "different column sharing scan position cannot prune partitions",
			filters:  []*plan.Expr{makeNamedEqualExpr(0, "hidden_key", 1)},
			metadata: namedRangePartitionMetadata("a"),
			want:     []int{0, 1, 2},
		},
		{
			name:     "same column at compact scan position prunes partitions",
			filters:  []*plan.Expr{makeNamedEqualExpr(1, "range_probe.a", 1)},
			metadata: namedRangePartitionMetadata("a"),
			want:     []int{1},
		},
		{
			name:     "dotted column name must not alias partition column",
			filters:  []*plan.Expr{makeNamedEqualExpr(0, "t.a.b", 1)},
			metadata: namedRangePartitionMetadata("b"),
			want:     []int{0, 1, 2},
		},
		{
			name:     "dotted alias cannot be distinguished from dotted partition column",
			filters:  []*plan.Expr{makeNamedEqualExpr(1, "x.a.b", 1)},
			metadata: namedRangePartitionMetadata("a.b"),
			want:     []int{0, 1, 2},
		},
		{
			name:    "empty filters",
			filters: []*plan.Expr{},
			metadata: partition.PartitionMetadata{
				Method: partition.PartitionMethod_Range,
				Partitions: []partition.Partition{
					{Position: 0, Expr: newTestRangeExpr("a", 0)},
					{Position: 1, Expr: newTestRangeExpr("a", 1)},
					{Position: 2, Expr: newTestRangeExpr("a", 2)},
				},
			},
			want:    []int{0, 1, 2},
			wantErr: false,
		},
		{
			// a = 1
			// a < 1
			// 1 <= a < 2
			// 2 <= a < 3
			name: "range filter - equal condition",
			filters: []*plan.Expr{
				makeEqualExpr(0, 1),
			},
			metadata: partition.PartitionMetadata{
				Method: partition.PartitionMethod_Range,
				Partitions: []partition.Partition{
					{Position: 0, Expr: newTestRangeExpr("a", 0)},
					{Position: 1, Expr: newTestRangeExpr("a", 1)},
					{Position: 2, Expr: newTestRangeExpr("a", 2)},
				},
			},
			want:    []int{1},
			wantErr: false,
		},
		{
			// a = 5
			// a % 3
			name: "hash filter - equal condition",
			filters: []*plan.Expr{
				makeEqualExpr(0, 5),
			},
			metadata: partition.PartitionMetadata{
				Method: partition.PartitionMethod_Hash,
				Partitions: []partition.Partition{
					{Position: 0, Expr: newTestHashExpr("a", 0)},
					{Position: 1, Expr: newTestHashExpr("a", 1)},
					{Position: 2, Expr: newTestHashExpr("a", 2)},
				},
			},
			want:    []int{2},
			wantErr: false,
		},
		{
			// a = 1, 2, 3 -> int32
			// a in (1, 2)
			name: "list filter - in condition",
			filters: []*plan.Expr{
				makeInExpr(0, []int32{1, 2, 3}),
			},
			metadata: partition.PartitionMetadata{
				Method: partition.PartitionMethod_List,
				Partitions: []partition.Partition{
					{Position: 0, Expr: newTestValuesInExpr("a")},
					{Position: 1, Expr: newTestValuesInExpr("a")},
					{Position: 2, Expr: newTestValuesInExpr("a")},
				},
			},
			want:    []int{0, 1, 2},
			wantErr: false,
		},
		{
			// a = 1 or a = 2
			// a in (1, 2)
			name: "list filter - or condition",
			filters: []*plan.Expr{
				makeOrExpr(
					makeEqualExprInt32(0, 1),
					makeEqualExprInt32(0, 2),
				),
			},
			metadata: partition.PartitionMetadata{
				Method: partition.PartitionMethod_List,
				Partitions: []partition.Partition{
					{Position: 0, Expr: newTestValuesInExpr("a")},
					{Position: 1, Expr: newTestValuesInExpr("a")},
					{Position: 2, Expr: newTestValuesInExpr("a")},
				},
			},
			want:    []int{0, 1, 2},
			wantErr: false,
		},
		{
			// a = 1 and a = 2
			// a in (1, 2)
			name: "list filter - and condition",
			filters: []*plan.Expr{
				makeAndExpr(
					makeEqualExprInt32(0, 1),
					makeEqualExprInt32(0, 2),
				),
			},
			metadata: partition.PartitionMetadata{
				Method: partition.PartitionMethod_List,
				Partitions: []partition.Partition{
					{Position: 0, Expr: newTestValuesInExpr("a")},
					{Position: 1, Expr: newTestValuesInExpr("a")},
					{Position: 2, Expr: newTestValuesInExpr("a")},
				},
			},
			want:    []int{0, 1, 2},
			wantErr: false,
		},
		{
			name: "range filter - and condition",
			filters: []*plan.Expr{
				makeAndExpr(
					makeGreaterEqualExpr(0, 15),
					makeLessEqualExpr(0, 25),
				),
			},
			metadata: partition.PartitionMetadata{
				Method: partition.PartitionMethod_Range,
				Partitions: []partition.Partition{
					{Position: 0, Expr: newTestRangeExpr("a", 0)},
					{Position: 1, Expr: newTestRangeExpr("a", 1)},
					{Position: 2, Expr: newTestRangeExpr("a", 2)},
				},
			},
			want:    []int{0, 1, 2},
			wantErr: false,
		},
		{
			// a = 5 or a = 8
			// a % 3
			name: "hash filter - or condition",
			filters: []*plan.Expr{
				makeOrExpr(
					makeEqualExpr(0, 5),
					makeEqualExpr(0, 8),
				),
			},
			metadata: partition.PartitionMetadata{
				Method: partition.PartitionMethod_Hash,
				Partitions: []partition.Partition{
					{Position: 0, Expr: newTestHashExpr("a", 0)},
					{Position: 1, Expr: newTestHashExpr("a", 1)},
					{Position: 2, Expr: newTestHashExpr("a", 2)},
				},
			},
			want:    []int{2},
			wantErr: false,
		},
		{
			// a = 5 and a = 8
			// a % 3
			name: "hash filter - and condition",
			filters: []*plan.Expr{
				makeAndExpr(
					makeEqualExpr(0, 5),
					makeEqualExpr(0, 8),
				),
			},
			metadata: partition.PartitionMetadata{
				Method: partition.PartitionMethod_Hash,
				Partitions: []partition.Partition{
					{Position: 0, Expr: newTestHashExpr("a", 0)},
					{Position: 1, Expr: newTestHashExpr("a", 1)},
					{Position: 2, Expr: newTestHashExpr("a", 2)},
				},
			},
			want:    []int{2},
			wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := Filter(proc, tt.filters, tt.metadata)
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.ElementsMatch(t, tt.want, got)
		})
	}
}

// BenchmarkListFilterExprLargeOr isolates the nested predicate shape involved
// in pruning a large CDC batch. Every recursive level must not clone the entire
// remaining expression tree.
func BenchmarkListFilterExprLargeOr(b *testing.B) {
	mp := mpool.MustNewZeroNoFixed()
	proc := process.NewTopProcess(
		context.Background(),
		mp,
		nil, nil, nil, nil, nil, nil, nil, nil, nil,
	)
	defer proc.Free()

	const rowsPerBatch = 512
	expr := makeEqualExprInt32(0, 0)
	for i := 1; i < rowsPerBatch; i++ {
		expr = makeOrExpr(expr, makeEqualExprInt32(0, int32(i)))
	}
	metadata := partition.PartitionMetadata{
		Method: partition.PartitionMethod_List,
		Partitions: []partition.Partition{
			{Position: 0, Expr: newTestValuesInExpr("a")},
		},
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _, err := listFilterExpr(proc, 0, expr, metadata)
		require.NoError(b, err)
	}
}

// BenchmarkListFilterCompositeKeyDelete models the DELETE generated by the
// Flink CDC upsert path before its multi-row INSERT:
//
//	DELETE FROM t WHERE (pk1=? AND pk2=?) OR (pk1=? AND pk2=?) ...
func BenchmarkListFilterCompositeKeyDelete(b *testing.B) {
	mp := mpool.MustNewZeroNoFixed()
	proc := process.NewTopProcess(
		context.Background(),
		mp,
		nil, // no txn client
		nil, // no txn operator
		nil, // no file service
		nil, // no lock service
		nil, // no query client
		nil, // no hakeeper
		nil, // no udf service
		nil, // no auto increase
		nil,
	)
	defer proc.Free()

	expr := makeAndExpr(makeEqualExprInt32(0, 0), makeEqualExprInt32(1, 0))
	for i := int32(1); i < 512; i++ {
		row := makeAndExpr(makeEqualExprInt32(0, i), makeEqualExprInt32(1, i))
		expr = makeOrExpr(expr, row)
	}
	metadata := partition.PartitionMetadata{
		Method: partition.PartitionMethod_List,
		Partitions: []partition.Partition{
			{Position: 0, Expr: newTestValuesInExpr("a")},
		},
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, err := Filter(proc, []*plan.Expr{expr}, metadata)
		require.NoError(b, err)
	}
}

// Helper functions to create test expressions
func makeEqualExpr(colPos int32, value int64) *plan.Expr {
	return &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_bool)},
		Expr: &plan.Expr_F{
			F: &plan.Function{
				Func: &plan.ObjectRef{
					ObjName: "=",
				},
				Args: []*plan.Expr{
					{
						Typ: plan.Type{Id: int32(types.T_int64)},
						Expr: &plan.Expr_Col{
							Col: &plan.ColRef{
								ColPos: colPos,
							},
						},
					},
					{
						Expr: &plan.Expr_Lit{
							Lit: &plan.Literal{
								Isnull: false,
								Value: &plan.Literal_I64Val{
									I64Val: value,
								},
							},
						},
						Typ: plan.Type{
							Id: int32(types.T_int64),
						},
					},
				},
			},
		},
	}
}

func makeNamedEqualExpr(colPos int32, name string, value int64) *plan.Expr {
	expr := makeEqualExpr(colPos, value)
	expr.GetF().Args[0].GetCol().Name = name
	return expr
}

func namedRangePartitionMetadata(name string) partition.PartitionMetadata {
	return partition.PartitionMetadata{
		Method: partition.PartitionMethod_Range,
		Partitions: []partition.Partition{
			{Position: 0, Expr: newTestRangeExpr(name, 0)},
			{Position: 1, Expr: newTestRangeExpr(name, 1)},
			{Position: 2, Expr: newTestRangeExpr(name, 2)},
		},
	}
}

func makeEqualExprInt32(colPos int32, value int32) *plan.Expr {
	return &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_bool)},
		Expr: &plan.Expr_F{
			F: &plan.Function{
				Func: &plan.ObjectRef{
					ObjName: "=",
				},
				Args: []*plan.Expr{
					{
						Typ: plan.Type{Id: int32(types.T_int32)},
						Expr: &plan.Expr_Col{
							Col: &plan.ColRef{
								ColPos: colPos,
							},
						},
					},
					{
						Expr: &plan.Expr_Lit{
							Lit: &plan.Literal{
								Isnull: false,
								Value: &plan.Literal_I32Val{
									I32Val: value,
								},
							},
						},
						Typ: plan.Type{
							Id: int32(types.T_int32),
						},
					},
				},
			},
		},
	}
}

func makeInExpr(colPos int32, values []int32) *plan.Expr {
	list := make([]*plan.Expr, len(values))
	for i, v := range values {
		list[i] = &plan.Expr{
			Expr: &plan.Expr_Lit{
				Lit: &plan.Literal{
					Isnull: false,
					Value: &plan.Literal_I32Val{
						I32Val: v,
					},
				},
			},
			Typ: plan.Type{
				Id: int32(types.T_int32),
			},
		}
	}
	return &plan.Expr{
		Typ: plan.Type{Id: 10},
		Expr: &plan.Expr_F{
			F: &plan.Function{
				Func: &plan.ObjectRef{
					ObjName: "in",
				},
				Args: []*plan.Expr{
					{
						Expr: &plan.Expr_Col{
							Col: &plan.ColRef{
								ColPos: colPos,
							},
						},
					},
					{
						Expr: &plan.Expr_List{
							List: &plan.ExprList{
								List: list,
							},
						},
					},
				},
			},
		},
	}
}

func newTestHashExpr(col string, id uint64) *plan.Expr {
	return &plan.Expr{
		Typ: plan.Type{Id: 10},
		Expr: &plan.Expr_F{
			F: &plan.Function{
				Func: &plan.ObjectRef{
					Obj:     0,
					ObjName: "=",
				},
				Args: []*plan.Expr{
					{
						Typ: plan.Type{Id: 28},
						Expr: &plan.Expr_F{
							F: &plan.Function{
								Func: &plan.ObjectRef{
									Obj:     64424509440,
									ObjName: "%",
								},
								Args: []*plan.Expr{
									{
										Typ: plan.Type{Id: 28},
										Expr: &plan.Expr_F{
											F: &plan.Function{
												Func: &plan.ObjectRef{
													Obj:     90194313216,
													ObjName: "cast",
												},
												Args: []*plan.Expr{
													{
														Typ: plan.Type{Id: 22},
														Expr: &plan.Expr_Col{
															Col: &plan.ColRef{
																RelPos: 1,
																ColPos: 0,
																Name:   col,
															},
														},
													},
													{
														Typ:  plan.Type{Id: 28},
														Expr: &plan.Expr_T{T: &plan.TargetType{}},
													},
												},
											},
										},
									},
									{
										Typ: plan.Type{Id: 28},
										Expr: &plan.Expr_Lit{
											Lit: &plan.Literal{
												Value: &plan.Literal_U64Val{U64Val: 3},
											},
										},
									},
								},
							},
						},
					},
					{
						Typ: plan.Type{Id: 28},
						Expr: &plan.Expr_Lit{
							Lit: &plan.Literal{
								Value: &plan.Literal_U64Val{U64Val: id},
							},
						},
					},
				},
			},
		},
	}
}

func newTestRangeExpr(col string, partitionNum int64) *plan.Expr {
	if partitionNum == 0 {
		// a < 1
		return &plan.Expr{
			Typ: plan.Type{Id: 10},
			Expr: &plan.Expr_F{
				F: &plan.Function{
					Func: &plan.ObjectRef{
						ObjName: "<",
						Obj:     17179869184,
					},
					Args: []*plan.Expr{
						{
							Typ: plan.Type{Id: 22},
							Expr: &plan.Expr_Col{
								Col: &plan.ColRef{RelPos: 1, ColPos: 0, Name: col},
							},
						},
						{
							Typ: plan.Type{Id: 22},
							Expr: &plan.Expr_F{
								F: &plan.Function{
									Func: &plan.ObjectRef{
										Obj:     90194313216,
										ObjName: "cast",
									},
									Args: []*plan.Expr{
										{
											Typ: plan.Type{Id: 23},
											Expr: &plan.Expr_Lit{
												Lit: &plan.Literal{
													Value: &plan.Literal_I64Val{I64Val: 1},
												},
											},
										},
										{
											Typ:  plan.Type{Id: 22},
											Expr: &plan.Expr_T{T: &plan.TargetType{}},
										},
									},
								},
							},
						},
					},
				},
			},
		}
	} else {
		// partitionNum <= a < partitionNum + 1
		return &plan.Expr{
			Typ: plan.Type{Id: 10},
			Expr: &plan.Expr_F{
				F: &plan.Function{
					Func: &plan.ObjectRef{
						ObjName: "and",
						Obj:     73014444032,
					},
					Args: []*plan.Expr{
						// partitionNum <= a
						{
							Typ: plan.Type{Id: 10},
							Expr: &plan.Expr_F{
								F: &plan.Function{
									Func: &plan.ObjectRef{
										ObjName: ">=",
										Obj:     12884901888,
									},
									Args: []*plan.Expr{
										{
											Typ: plan.Type{Id: 22},
											Expr: &plan.Expr_Col{
												Col: &plan.ColRef{RelPos: 1, ColPos: 0, Name: col},
											},
										},
										{
											Typ: plan.Type{Id: 22},
											Expr: &plan.Expr_F{
												F: &plan.Function{
													Func: &plan.ObjectRef{
														Obj:     90194313216,
														ObjName: "cast",
													},
													Args: []*plan.Expr{
														{
															Typ: plan.Type{Id: 23},
															Expr: &plan.Expr_Lit{
																Lit: &plan.Literal{
																	Value: &plan.Literal_I64Val{I64Val: partitionNum},
																},
															},
														},
														{
															Typ:  plan.Type{Id: 22},
															Expr: &plan.Expr_T{T: &plan.TargetType{}},
														},
													},
												},
											},
										},
									},
								},
							},
						},
						// a < partitionNum + 1
						{
							Typ: plan.Type{Id: 10},
							Expr: &plan.Expr_F{
								F: &plan.Function{
									Func: &plan.ObjectRef{
										ObjName: "<",
										Obj:     17179869184,
									},
									Args: []*plan.Expr{
										{
											Typ: plan.Type{Id: 22},
											Expr: &plan.Expr_Col{
												Col: &plan.ColRef{RelPos: 1, ColPos: 0, Name: col},
											},
										},
										{
											Typ: plan.Type{Id: 22},
											Expr: &plan.Expr_F{
												F: &plan.Function{
													Func: &plan.ObjectRef{
														Obj:     90194313216,
														ObjName: "cast",
													},
													Args: []*plan.Expr{
														{
															Typ: plan.Type{Id: 23},
															Expr: &plan.Expr_Lit{
																Lit: &plan.Literal{
																	Value: &plan.Literal_I64Val{I64Val: partitionNum + 1},
																},
															},
														},
														{
															Typ:  plan.Type{Id: 22},
															Expr: &plan.Expr_T{T: &plan.TargetType{}},
														},
													},
												},
											},
										},
									},
								},
							},
						},
					},
				},
			},
		}
	}
}

func newTestValuesInExpr(col string) *plan.Expr {
	return &plan.Expr{
		Typ: plan.Type{Id: 10},
		Expr: &plan.Expr_F{
			F: &plan.Function{
				Func: &plan.ObjectRef{
					ObjName: "in",
					Obj:     506806140934,
				},
				Args: []*plan.Expr{
					{
						Typ: plan.Type{Id: 22},
						Expr: &plan.Expr_Col{
							Col: &plan.ColRef{RelPos: 1, ColPos: 0, Name: col},
						},
					},
					{
						Typ: plan.Type{Id: 202},
						Expr: &plan.Expr_List{
							List: &plan.ExprList{
								List: []*plan.Expr{
									{
										Typ: plan.Type{Id: 22},
										Expr: &plan.Expr_F{
											F: &plan.Function{
												Func: &plan.ObjectRef{
													Obj:     90194313216,
													ObjName: "cast",
												},
												Args: []*plan.Expr{
													{
														Typ: plan.Type{Id: 23},
														Expr: &plan.Expr_Lit{
															Lit: &plan.Literal{
																Value: &plan.Literal_I64Val{I64Val: 1},
															},
														},
													},
													{
														Typ:  plan.Type{Id: 22},
														Expr: &plan.Expr_T{T: &plan.TargetType{}},
													},
												},
											},
										},
									},
									{
										Typ: plan.Type{Id: 22},
										Expr: &plan.Expr_F{
											F: &plan.Function{
												Func: &plan.ObjectRef{ObjName: "cast", Obj: 90194313216},
												Args: []*plan.Expr{
													{
														Typ: plan.Type{Id: 23},
														Expr: &plan.Expr_Lit{
															Lit: &plan.Literal{
																Value: &plan.Literal_I64Val{I64Val: 2},
															},
														},
													},
													{
														Typ:  plan.Type{Id: 22},
														Expr: &plan.Expr_T{T: &plan.TargetType{}},
													},
												},
											},
										},
									},
								},
							},
						},
					},
				},
			},
		},
	}
}

func makeOrExpr(left, right *plan.Expr) *plan.Expr {
	return &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_bool)},
		Expr: &plan.Expr_F{
			F: &plan.Function{
				Func: &plan.ObjectRef{
					ObjName: "or",
				},
				Args: []*plan.Expr{left, right},
			},
		},
	}
}

func makeAndExpr(left, right *plan.Expr) *plan.Expr {
	return &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_bool)},
		Expr: &plan.Expr_F{
			F: &plan.Function{
				Func: &plan.ObjectRef{
					ObjName: "and",
				},
				Args: []*plan.Expr{left, right},
			},
		},
	}
}

func makeGreaterEqualExpr(colPos int32, value int64) *plan.Expr {
	return &plan.Expr{
		Expr: &plan.Expr_F{
			F: &plan.Function{
				Func: &plan.ObjectRef{
					ObjName: ">=",
				},
				Args: []*plan.Expr{
					{
						Expr: &plan.Expr_Col{
							Col: &plan.ColRef{
								ColPos: colPos,
							},
						},
					},
					{
						Expr: &plan.Expr_Lit{
							Lit: &plan.Literal{
								Isnull: false,
								Value: &plan.Literal_I64Val{
									I64Val: value,
								},
							},
						},
						Typ: plan.Type{
							Id: int32(types.T_int64),
						},
					},
				},
			},
		},
	}
}

func makeLessEqualExpr(colPos int32, value int64) *plan.Expr {
	return &plan.Expr{
		Expr: &plan.Expr_F{
			F: &plan.Function{
				Func: &plan.ObjectRef{
					ObjName: "<=",
				},
				Args: []*plan.Expr{
					{
						Expr: &plan.Expr_Col{
							Col: &plan.ColRef{
								ColPos: colPos,
							},
						},
					},
					{
						Expr: &plan.Expr_Lit{
							Lit: &plan.Literal{
								Isnull: false,
								Value: &plan.Literal_I64Val{
									I64Val: value,
								},
							},
						},
						Typ: plan.Type{
							Id: int32(types.T_int64),
						},
					},
				},
			},
		},
	}
}

func TestConvertFoldExprToNormal(t *testing.T) {
	tests := []struct {
		name    string
		expr    *plan.Expr
		want    *plan.Expr
		wantErr bool
	}{
		{
			name: "constant fold expression - int64",
			expr: &plan.Expr{
				Typ: plan.Type{Id: int32(types.T_int64)},
				Expr: &plan.Expr_Fold{
					Fold: &plan.FoldVal{
						IsConst: true,
						Data:    types.EncodeInt64(&[]int64{42}[0]),
					},
				},
			},
			want: &plan.Expr{
				Typ: plan.Type{Id: int32(types.T_int64)},
				Expr: &plan.Expr_Lit{
					Lit: &plan.Literal{
						Value: &plan.Literal_I64Val{I64Val: 42},
					},
				},
			},
			wantErr: false,
		},
		{
			name: "constant fold expression - int32",
			expr: &plan.Expr{
				Typ: plan.Type{Id: int32(types.T_int32)},
				Expr: &plan.Expr_Fold{
					Fold: &plan.FoldVal{
						IsConst: true,
						Data:    types.EncodeInt32(&[]int32{42}[0]),
					},
				},
			},
			want: &plan.Expr{
				Typ: plan.Type{Id: int32(types.T_int32)},
				Expr: &plan.Expr_Lit{
					Lit: &plan.Literal{
						Value: &plan.Literal_I32Val{I32Val: 42},
					},
				},
			},
			wantErr: false,
		},
		{
			name: "constant fold expression - float64",
			expr: &plan.Expr{
				Typ: plan.Type{Id: int32(types.T_float64)},
				Expr: &plan.Expr_Fold{
					Fold: &plan.FoldVal{
						IsConst: true,
						Data:    types.EncodeFloat64(&[]float64{42.5}[0]),
					},
				},
			},
			want: &plan.Expr{
				Typ: plan.Type{Id: int32(types.T_float64)},
				Expr: &plan.Expr_Lit{
					Lit: &plan.Literal{
						Value: &plan.Literal_Dval{Dval: 42.5},
					},
				},
			},
			wantErr: false,
		},
		{
			name: "constant fold expression - bool",
			expr: &plan.Expr{
				Typ: plan.Type{Id: int32(types.T_bool)},
				Expr: &plan.Expr_Fold{
					Fold: &plan.FoldVal{
						IsConst: true,
						Data:    types.EncodeBool(&[]bool{true}[0]),
					},
				},
			},
			want: &plan.Expr{
				Typ: plan.Type{Id: int32(types.T_bool)},
				Expr: &plan.Expr_Lit{
					Lit: &plan.Literal{
						Value: &plan.Literal_Bval{Bval: true},
					},
				},
			},
			wantErr: false,
		},
		{
			name: "constant fold expression - varchar",
			expr: &plan.Expr{
				Typ: plan.Type{Id: int32(types.T_varchar)},
				Expr: &plan.Expr_Fold{
					Fold: &plan.FoldVal{
						IsConst: true,
						Data:    []byte("test"),
					},
				},
			},
			want: &plan.Expr{
				Typ: plan.Type{Id: int32(types.T_varchar)},
				Expr: &plan.Expr_Lit{
					Lit: &plan.Literal{
						Value: &plan.Literal_Sval{Sval: "test"},
					},
				},
			},
			wantErr: false,
		},
		{
			name: "function expression",
			expr: &plan.Expr{
				Typ: plan.Type{Id: int32(types.T_bool)},
				Expr: &plan.Expr_F{
					F: &plan.Function{
						Func: &plan.ObjectRef{ObjName: "="},
						Args: []*plan.Expr{
							{
								Expr: &plan.Expr_Col{
									Col: &plan.ColRef{ColPos: 0},
								},
							},
							{
								Expr: &plan.Expr_Lit{
									Lit: &plan.Literal{
										Value: &plan.Literal_I64Val{I64Val: 42},
									},
								},
							},
						},
					},
				},
			},
			wantErr: false,
		},
		{
			name: "vector fold expression",
			expr: &plan.Expr{
				Typ: plan.Type{Id: int32(types.T_int64)},
				Expr: &plan.Expr_Fold{
					Fold: &plan.FoldVal{
						IsConst: false,
						Data: func() []byte {
							mp := mpool.MustNewZeroNoFixed()
							vec := vector.NewVec(types.T_int64.ToType())
							_ = vector.AppendFixed[int64](vec, int64(1), false, mp)
							data, _ := vec.MarshalBinary()
							return data
						}(),
					},
				},
			},
			want: &plan.Expr{
				Typ: plan.Type{Id: int32(types.T_int64)},
				Expr: &plan.Expr_Vec{
					Vec: &plan.LiteralVec{
						Len: 1,
						Data: func() []byte {
							mp := mpool.MustNewZeroNoFixed()
							vec := vector.NewVec(types.T_int64.ToType())
							_ = vector.AppendFixed[int64](vec, int64(1), false, mp)
							vec.InplaceSortAndCompact()
							data, _ := vec.MarshalBinary()
							return data
						}(),
					},
				},
			},
			wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ConvertFoldExprToNormal(tt.expr)
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			if tt.want != nil {
				require.Equal(t, tt.want, got)
			}
		})
	}
}

func TestGetConstantFromBytes(t *testing.T) {
	tests := []struct {
		name     string
		data     []byte
		typ      plan.Type
		expected *plan.Literal
	}{
		{
			name: "bool type",
			data: types.EncodeBool(&[]bool{true}[0]),
			typ: plan.Type{
				Id: int32(types.T_bool),
			},
			expected: &plan.Literal{
				Value: &plan.Literal_Bval{Bval: true},
			},
		},
		{
			name: "int8 type",
			data: types.EncodeInt8(&[]int8{42}[0]),
			typ: plan.Type{
				Id: int32(types.T_int8),
			},
			expected: &plan.Literal{
				Value: &plan.Literal_I32Val{I32Val: 42},
			},
		},
		{
			name: "int16 type",
			data: types.EncodeInt16(&[]int16{42}[0]),
			typ: plan.Type{
				Id: int32(types.T_int16),
			},
			expected: &plan.Literal{
				Value: &plan.Literal_I32Val{I32Val: 42},
			},
		},
		{
			name: "int32 type",
			data: types.EncodeInt32(&[]int32{42}[0]),
			typ: plan.Type{
				Id: int32(types.T_int32),
			},
			expected: &plan.Literal{
				Value: &plan.Literal_I32Val{I32Val: 42},
			},
		},
		{
			name: "int64 type",
			data: types.EncodeInt64(&[]int64{42}[0]),
			typ: plan.Type{
				Id: int32(types.T_int64),
			},
			expected: &plan.Literal{
				Value: &plan.Literal_I64Val{I64Val: 42},
			},
		},
		{
			name: "uint8 type",
			data: types.EncodeUint8(&[]uint8{42}[0]),
			typ: plan.Type{
				Id: int32(types.T_uint8),
			},
			expected: &plan.Literal{
				Value: &plan.Literal_U32Val{U32Val: 42},
			},
		},
		{
			name: "uint16 type",
			data: types.EncodeUint16(&[]uint16{42}[0]),
			typ: plan.Type{
				Id: int32(types.T_uint16),
			},
			expected: &plan.Literal{
				Value: &plan.Literal_U32Val{U32Val: 42},
			},
		},
		{
			name: "uint32 type",
			data: types.EncodeUint32(&[]uint32{42}[0]),
			typ: plan.Type{
				Id: int32(types.T_uint32),
			},
			expected: &plan.Literal{
				Value: &plan.Literal_U32Val{U32Val: 42},
			},
		},
		{
			name: "uint64 type",
			data: types.EncodeUint64(&[]uint64{42}[0]),
			typ: plan.Type{
				Id: int32(types.T_uint64),
			},
			expected: &plan.Literal{
				Value: &plan.Literal_U64Val{U64Val: 42},
			},
		},
		{
			name: "float32 type",
			data: types.EncodeFloat32(&[]float32{42.5}[0]),
			typ: plan.Type{
				Id: int32(types.T_float32),
			},
			expected: &plan.Literal{
				Value: &plan.Literal_Fval{Fval: 42.5},
			},
		},
		{
			name: "float64 type",
			data: types.EncodeFloat64(&[]float64{42.5}[0]),
			typ: plan.Type{
				Id: int32(types.T_float64),
			},
			expected: &plan.Literal{
				Value: &plan.Literal_Dval{Dval: 42.5},
			},
		},
		{
			name: "date type",
			data: types.EncodeDate(&[]types.Date{42}[0]),
			typ: plan.Type{
				Id: int32(types.T_date),
			},
			expected: &plan.Literal{
				Value: &plan.Literal_Dateval{Dateval: 42},
			},
		},
		{
			name: "datetime type",
			data: types.EncodeDatetime(&[]types.Datetime{42}[0]),
			typ: plan.Type{
				Id: int32(types.T_datetime),
			},
			expected: &plan.Literal{
				Value: &plan.Literal_Datetimeval{Datetimeval: 42},
			},
		},
		{
			name: "timestamp type",
			data: types.EncodeTimestamp(&[]types.Timestamp{42}[0]),
			typ: plan.Type{
				Id: int32(types.T_timestamp),
			},
			expected: &plan.Literal{
				Value: &plan.Literal_Timestampval{Timestampval: 42},
			},
		},
		{
			name: "decimal64 type",
			data: types.EncodeDecimal64(&[]types.Decimal64{42}[0]),
			typ: plan.Type{
				Id: int32(types.T_decimal64),
			},
			expected: &plan.Literal{
				Value: &plan.Literal_Decimal64Val{Decimal64Val: &plan.Decimal64{A: 42}},
			},
		},
		{
			name: "decimal128 type",
			data: types.EncodeDecimal128(&[]types.Decimal128{{B0_63: 42, B64_127: 0}}[0]),
			typ: plan.Type{
				Id: int32(types.T_decimal128),
			},
			expected: &plan.Literal{
				Value: &plan.Literal_Decimal128Val{Decimal128Val: &plan.Decimal128{A: 42, B: 0}},
			},
		},
		{
			name: "varchar type",
			data: []byte("test"),
			typ: plan.Type{
				Id: int32(types.T_varchar),
			},
			expected: &plan.Literal{
				Value: &plan.Literal_Sval{Sval: "test"},
			},
		},
		{
			name: "empty data",
			data: []byte{},
			typ: plan.Type{
				Id: int32(types.T_int64),
			},
			expected: nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := getConstantFromBytes(tt.data, tt.typ)
			if err != nil {
				t.Errorf("getConstantFromBytes() error = %v", err)
				return
			}
			if !reflect.DeepEqual(result, tt.expected) {
				t.Errorf("getConstantFromBytes() = %v, want %v", result, tt.expected)
			}
		})
	}
}

func TestMergeSortedSlices(t *testing.T) {
	tests := []struct {
		name   string
		slice1 []int
		slice2 []int
		want   []int
	}{
		{
			name:   "empty slices",
			slice1: []int{},
			slice2: []int{},
			want:   []int{},
		},
		{
			name:   "one empty slice",
			slice1: []int{1, 2, 3},
			slice2: []int{},
			want:   []int{1, 2, 3},
		},
		{
			name:   "no duplicates",
			slice1: []int{1, 3, 5},
			slice2: []int{2, 4, 6},
			want:   []int{1, 2, 3, 4, 5, 6},
		},
		{
			name:   "with duplicates",
			slice1: []int{1, 2, 3},
			slice2: []int{2, 3, 4},
			want:   []int{1, 2, 3, 4},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := mergeSortedSlices(tt.slice1, tt.slice2)
			require.Equal(t, tt.want, got)
		})
	}
}

func TestIntersectSortedSlices(t *testing.T) {
	tests := []struct {
		name   string
		slice1 []int
		slice2 []int
		want   []int
	}{
		{
			name:   "empty slices",
			slice1: []int{},
			slice2: []int{},
			want:   []int{},
		},
		{
			name:   "one empty slice",
			slice1: []int{1, 2, 3},
			slice2: []int{},
			want:   []int{},
		},
		{
			name:   "no intersection",
			slice1: []int{1, 3, 5},
			slice2: []int{2, 4, 6},
			want:   []int{},
		},
		{
			name:   "with intersection",
			slice1: []int{1, 2, 3},
			slice2: []int{2, 3, 4},
			want:   []int{2, 3},
		},
		{
			name:   "with duplicates",
			slice1: []int{1, 2, 2, 3},
			slice2: []int{2, 2, 3, 4},
			want:   []int{2, 3},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := intersectSortedSlices(tt.slice1, tt.slice2)
			require.Equal(t, tt.want, got)
		})
	}
}

func boundListPartitions(t *testing.T, key string) partition.PartitionMetadata {
	t.Helper()
	stmt, err := mysql.ParseOne(t.Context(), "create table t(a int) partition by list("+key+") (partition p1 values in (1,2), partition p2 values in (3))", 1)
	require.NoError(t, err)
	defer stmt.Free()
	built, err := plan2.BuildPlan(plan2.NewMockOptimizer(false).CurrentContext(), stmt, false)
	require.NoError(t, err)
	meta := partition.PartitionMetadata{Method: partition.PartitionMethod_List}
	for i, def := range built.GetDdl().GetCreateTable().TableDef.Partition.PartitionDefs {
		meta.Partitions = append(meta.Partitions, partition.Partition{Position: uint32(i), Expr: def.Def})
	}
	return meta
}

func TestListFilterBoundValues(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	proc := process.NewTopProcess(t.Context(), mp, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	t.Cleanup(func() { proc.Free(); require.Zero(t, mp.CurrNB()) })
	meta := boundListPartitions(t, "a")
	for _, tc := range []struct {
		key       int32
		partition int
	}{{1, 0}, {3, 1}, {2, 0}} {
		got, err := Filter(proc, []*plan.Expr{makeEqualExprInt32(0, tc.key)}, meta)
		require.NoError(t, err)
		require.Equal(t, []int{tc.partition}, got)
	}
	// The stored domains for abs(a) do not give a safe set of raw a values.
	got, err := Filter(proc, []*plan.Expr{makeEqualExprInt32(0, 1)}, boundListPartitions(t, "abs(a)"))
	require.NoError(t, err)
	require.ElementsMatch(t, []int{0, 1}, got)
}

func TestPartitionImageCoverage(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	proc := process.NewTopProcess(t.Context(), mp, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	t.Cleanup(func() { proc.Free(); require.Zero(t, mp.CurrNB()) })
	meta := boundListPartitions(t, "a")
	input := batch.NewWithSize(2)
	defer input.Clean(mp)
	input.Vecs[0] = vector.NewVec(types.T_int32.ToType())
	input.Vecs[1] = vector.NewVec(types.T_Rowid.ToType())
	for i, key := range []int32{9, 1, 3} {
		require.NoError(t, vector.AppendFixed(input.Vecs[0], key, false, mp))
		require.NoError(t, vector.AppendFixed(input.Vecs[1], types.Rowid{byte(i)}, i == 0, mp))
	}
	input.SetRowCount(3)
	require.ErrorContains(t, Validate(proc, input, meta.Partitions), "no partition")
	result, err := PruneImage(proc, input, meta, []int{0}, input.Vecs[1])
	require.NoError(t, err)
	defer result.Close()
	var keys []int32
	result.Iter(func(pt partition.Partition, b *batch.Batch) bool {
		keys = append(keys, vector.MustFixedColNoTypeCheck[int32](b.Vecs[0])...)
		return true
	})
	require.Equal(t, []int32{1, 3}, keys)
	absent := vector.NewConstNull(types.T_Rowid.ToType(), input.RowCount(), mp)
	defer absent.Free(mp)
	empty, err := PruneImage(proc, input, meta, []int{0}, absent)
	require.NoError(t, err)
	defer empty.Close()
	require.True(t, empty.Empty())
	// The duplicate match for 1 must not cancel the missing match for 9.
	meta.Partitions = append(meta.Partitions, meta.Partitions[0])
	require.ErrorContains(t, Validate(proc, input, meta.Partitions), "multiple partitions")
}

func TestProjectedCompoundPartitionRows(t *testing.T) {
	for _, method := range []string{"hash", "linear hash"} {
		t.Run(method, func(t *testing.T) {
			mp := mpool.MustNewZeroNoFixed()
			proc := process.NewTopProcess(t.Context(), mp, nil, nil, nil, nil, nil, nil, nil, nil, nil)
			t.Cleanup(func() { proc.Free(); require.Zero(t, mp.CurrNB()) })
			stmt, err := mysql.ParseOne(t.Context(), "create table t(a bigint,x int,y int,z int,b bigint) partition by "+method+"(abs(a)+abs(b)) partitions 3", 1)
			require.NoError(t, err)
			defer stmt.Free()
			built, err := plan2.BuildPlan(plan2.NewMockOptimizer(false).CurrentContext(), stmt, false)
			require.NoError(t, err)
			meta := partition.PartitionMetadata{}
			for i, def := range built.GetDdl().GetCreateTable().TableDef.Partition.PartitionDefs {
				shifted := plan2.DeepCopyExpr(def.Def)
				require.NoError(t, bindPartitionSlots(shifted, map[int32]int{0: 1, 4: 5}, 6))
				meta.Partitions = append(meta.Partitions, partition.Partition{Position: uint32(i), Expr: def.Def, ExprWithRowID: shifted})
			}
			before, err := meta.Marshal()
			require.NoError(t, err)
			full := batch.NewWithSize(6)
			defer full.Clean(mp)
			for i := 0; i < 5; i++ {
				full.Vecs[i] = vector.NewVec(types.T_int64.ToType())
			}
			full.Vecs[5] = vector.NewVec(types.T_Rowid.ToType())
			for i, row := range [][5]int64{{7, 0, 0, 0, 7}, {-7, 9, 0, 0, 2}, {9, 4, 0, 0, -5}, {8, 1, 0, 0, 3}} {
				for j, v := range row {
					require.NoError(t, vector.AppendFixed(full.Vecs[j], v, false, mp))
				}
				require.NoError(t, vector.AppendFixed(full.Vecs[5], types.Rowid{byte(i)}, false, mp))
			}
			full.SetRowCount(4)
			route := func(cols, slots []int, rowID int) map[byte]uint32 {
				t.Helper()
				result, err := PruneProjected(proc, full.SelectColumns(cols, nil), meta, slots)
				require.NoError(t, err)
				defer result.Close()
				rows := make(map[byte]uint32)
				result.Iter(func(pt partition.Partition, bat *batch.Batch) bool {
					for _, rid := range vector.MustFixedColNoTypeCheck[types.Rowid](bat.Vecs[rowID]) {
						require.NotContains(t, rows, rid[0])
						rows[rid[0]] = pt.Position
					}
					return true
				})
				require.Len(t, rows, 4)
				return rows
			}
			want := route([]int{0, 1, 2, 3, 4, 5}, nil, 5)
			require.Equal(t, want, route([]int{5, 0, 1, 2, 3, 4}, nil, 0))
			require.Equal(t, want, route([]int{4, 0, 5}, []int{1, 0}, 2))
			require.Equal(t, want, route([]int{5, 4, 0}, []int{2, 1}, 0))
			require.Equal(t, want, route([]int{0, 4, 2, 5, 1}, []int{0, 1}, 3))
			short := full.SelectColumns([]int{0, 1, 5}, nil)
			_, err = PrunePartitionByExpr(proc, short, meta.Partitions[0], 0)
			require.ErrorContains(t, err, "missing partition column")
			_, err = PruneProjected(proc, short, meta, []int{0})
			require.ErrorContains(t, err, "expected 2 partition inputs")
			_, err = PruneProjected(proc, short, meta, []int{0, 4})
			require.ErrorContains(t, err, "invalid partition slot")
			after, err := meta.Marshal()
			require.NoError(t, err)
			require.Equal(t, before, after)
		})
	}
}
