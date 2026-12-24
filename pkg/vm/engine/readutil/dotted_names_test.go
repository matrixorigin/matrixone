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

package readutil

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
)

// dottedNamesTable has the columns pad (0..1), v (100..101) and x.v (200..201)
// in dottedNamesBlock.
func dottedNamesTable() *plan.TableDef {
	typ := plan.Type{Id: int32(types.T_int64)}
	return &plan.TableDef{
		Cols: []*plan.ColDef{
			{Name: "pad", Typ: typ}, {Name: "v", Typ: typ, Seqnum: 1}, {Name: "x.v", Typ: typ, Seqnum: 2},
		},
		Name2ColIndex: map[string]int32{"pad": 0, "v": 1, "x.v": 2},
	}
}

func dottedNamesBlock() objectio.BlockObject {
	meta := objectio.BuildMetaData(1, 3)
	block := meta.GetBlockMeta(0)
	block.BlockHeader().SetRows(2)
	for seqnum := range uint16(3) {
		zm := index.NewZM(types.T_int64, 0)
		for _, value := range []int64{int64(seqnum) * 100, int64(seqnum)*100 + 1} {
			index.UpdateZM(zm, types.EncodeInt64(&value))
		}
		block.MustGetColumn(seqnum).SetZoneMap(zm)
	}
	return block
}

func namedInt64Filter(name, op string, bounds ...int64) *plan.Expr {
	filter := int64FoldedFilter(op, bounds...)
	filter.GetF().Args[0].GetCol().Name = name
	return filter
}

func TestCompileFilterFindsDottedNames(t *testing.T) {
	for _, tc := range []struct {
		name  string
		value int64
	}{
		{"v", 100}, {"e.v", 100}, {"e_1.1.v", 100}, {"e.1.2.v", 100},
		{"e.x.v", 200}, {"e_1.1.x.v", 200}, {"pad", 0}, {"e_1.1.pad", 0},
	} {
		for _, filter := range []struct {
			op     string
			bounds []int64
		}{
			{"=", []int64{0}}, {">=", []int64{0}}, {"between", []int64{0, 0}},
		} {
			t.Run(tc.name+" "+filter.op, func(t *testing.T) {
				matches := func(value int64) bool {
					bounds := make([]int64, len(filter.bounds))
					for i := range bounds {
						bounds[i] = value
					}
					_, _, _, block, _, compiled, _ := CompileFilterExpr(namedInt64Filter(tc.name, filter.op, bounds...), dottedNamesTable(), nil)
					require.True(t, compiled)
					_, ok, err := block(0, dottedNamesBlock(), nil)
					require.NoError(t, err)
					return ok
				}
				require.True(t, matches(tc.value), "the block has this value")
				require.False(t, matches(tc.value+50), "the zone map of the column excludes this value")
			})
		}
	}
}

func TestCompileFilterSkipsNoDataByUnresolvedName(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	column := func(name string) *plan.Expr { return MakeColExprForTest(0, types.T_int64, name) }
	text := func(name string) *plan.Expr { return MakeColExprForTest(0, types.T_varchar, name) }
	fold := func(data []byte) *plan.Expr {
		return &plan.Expr{
			Typ:  plan.Type{Id: int32(types.T_varchar)},
			Expr: &plan.Expr_Fold{Fold: &plan.FoldVal{IsConst: true, Data: data}},
		}
	}
	// "x.v" is the column x.v without an alias, or the column v of the alias x.
	for _, name := range []string{"e_1.1.missing", "missing", "", "x.v"} {
		for _, filter := range []*plan.Expr{
			namedInt64Filter(name, "=", 1),
			namedInt64Filter(name, ">", 1),
			namedInt64Filter(name, "between", 1, 2),
			foldedFunction("in_range", []*plan.Expr{column(name), int64FoldedFilter("=", 1).GetF().Args[1], int64FoldedFilter("=", 2).GetF().Args[1], fold([]byte{0})}),
			foldedFunction("isnull", []*plan.Expr{column(name)}),
			foldedFunction("prefix_eq", []*plan.Expr{text(name), fold([]byte("a"))}),
			foldedFunction("prefix_between", []*plan.Expr{text(name), fold([]byte("a")), fold([]byte("b"))}),
			foldedFunction("prefix_in_range", []*plan.Expr{text(name), fold([]byte("a")), fold([]byte("b")), fold([]byte{0})}),
			MakeInExprForTest(column(name), []int64{1, 2}, types.T_int64, mp),
			foldedFunction("prefix_in", MakeInExprForTest(text(name), [][]byte{[]byte("a")}, types.T_varchar, mp).GetF().Args),
		} {
			t.Run(name+" "+filter.GetF().Func.ObjName, func(t *testing.T) {
				fast, load, object, block, seek, compiled, _ := CompileFilterExpr(filter, dottedNamesTable(), nil)
				require.False(t, compiled)
				require.Nil(t, fast)
				require.Nil(t, load)
				require.Nil(t, object)
				require.Nil(t, block)
				require.Nil(t, seek)
			})
		}
	}
}

func TestPrimaryKeyFilterFindsDottedNames(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	for _, tc := range []struct {
		pk, name string
		valid    bool
	}{
		{"v", "v", true}, {"v", "e.v", true}, {"v", "e_1.1.v", true}, {"v", "e_1.1.pad", false},
		// The column x.v is not the key v, and the reverse.
		{"v", "e.x.v", false}, {"v", "e_1.1.x.v", false}, {"x.v", "e.v", false},
		{"x.v", "e.x.v", true}, {"x.v", "e_1.1.x.v", true},
		{"pad", "e_1.1.missing", false}, {"pad", "missing", false},
	} {
		t.Run(tc.name+" of key "+tc.pk, func(t *testing.T) {
			table := dottedNamesTable()
			table.Pkey = &plan.PrimaryKeyDef{PkeyColName: tc.pk, Names: []string{tc.pk}}
			filter, err := ConstructBasePKFilter(namedInt64Filter(tc.name, "=", 7), table, mp)
			require.NoError(t, err)
			defer filter.Cleanup()
			require.Equal(t, tc.valid, filter.Valid)
		})
	}
}

func TestCandidateAndCollationFindDottedNames(t *testing.T) {
	table := dottedNamesTable()
	table.Cols[2].Typ = plan.Type{Id: int32(types.T_varchar), Charset: uint32(types.CharsetUTF8MB4UnicodeCI)}
	for name, want := range map[string]int{"e.v": 1, "e_1.1.v": 1, "e.x.v": 2, "e_1.1.x.v": 2} {
		// ColPos is local to the scan and must not be used.
		expr := MakeColExprForTest(0, types.T_int64, name)
		require.Same(t, table.Cols[want], candidateColumnDefinition(expr, table), name)
		require.Equal(t, want == 2, exprUsesUnicodeCollationColumn(expr, table), name)
	}
	require.Nil(t, candidateColumnDefinition(MakeColExprForTest(0, types.T_int64, "e_1.1.missing"), table))
}
