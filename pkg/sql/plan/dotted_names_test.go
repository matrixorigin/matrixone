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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
)

func TestGetColumnMapFindsDottedNames(t *testing.T) {
	table := &planpb.TableDef{
		Cols:          []*planpb.ColDef{{Name: "pad", Seqnum: 10}, {Name: "v", Seqnum: 11}, {Name: "x.v", Seqnum: 12}},
		Name2ColIndex: map[string]int32{"pad": 0, "v": 1, "x.v": 2},
	}
	for _, tc := range []struct {
		name string
		want map[int]int
	}{
		{"v", map[int]int{3: 11}}, {"e.v", map[int]int{3: 11}}, {"e_1.1.v", map[int]int{3: 11}},
		{"e.x.v", map[int]int{3: 12}}, {"e_1.1.x.v", map[int]int{3: 12}},
		{"pad", map[int]int{3: 10}}, {"e_1.1.missing", map[int]int{}}, {"", map[int]int{}},
		// The column x.v without an alias, or the column v of the alias x.
		{"x.v", map[int]int{}},
	} {
		columnMap := map[int]int{}
		GetColumnMapByExpr(makeExprOptInt64Col(0, 3, tc.name), table, columnMap)
		require.Equal(t, tc.want, columnMap, tc.name)
	}

	// The external scan has no columns in its table definition.
	columnMap, def, expr, maxCol := GetColumnsByExpr(makeExprOptInt64Col(0, 0, "r_1.1.v"), &planpb.TableDef{Name2ColIndex: table.Name2ColIndex})
	require.Equal(t, map[int]int{0: 1}, columnMap)
	require.Equal(t, []int{1}, def)
	require.Equal(t, []int{0}, expr)
	require.Equal(t, 1, maxCol)
}

// TestScanColumnNamesResolve checks the names that the planner gives to the
// columns of a scan. The readers must find the right column by them.
func TestScanColumnNamesResolve(t *testing.T) {
	ctx := NewMockCompilerContext(true, newPlanTestProcess(t))
	typ := planpb.Type{Id: int32(types.T_int64)}
	for i, def := range []*planpb.TableDef{
		{Name: "dotted_probe", Cols: []*planpb.ColDef{{Name: "pad", Typ: typ}, {Name: "v", Typ: typ}, {Name: "x.v", Typ: typ}}},
		{Name: "plain_probe", Cols: []*planpb.ColDef{{Name: "pad", Typ: typ}, {Name: "v", Typ: typ}}},
	} {
		def.TblId = uint64(35300 + i)
		def.Name2ColIndex = map[string]int32{}
		def.Pkey = &planpb.PrimaryKeyDef{PkeyColName: "pad", Names: []string{"pad"}}
		for pos, col := range def.Cols {
			col.Seqnum = uint32(pos)
			def.Name2ColIndex[col.Name] = int32(pos)
		}
		ctx.tables[def.Name] = def
		ctx.objects[def.Name] = &planpb.ObjectRef{Obj: int64(def.TblId), ObjName: def.Name, SchemaName: "tpch"}
	}
	for _, tc := range []struct {
		sql, name, column string
	}{
		{"select pad from dotted_probe as e where e.v = 1", "e.v", "v"},
		{"select pad from dotted_probe as e where e.`x.v` = 1", "e.x.v", "x.v"},
		// With the dots of the alias these names would be ambiguous.
		{"select pad from dotted_probe as `e.x` where `e.x`.v = 1", "e_x.v", "v"},
		{"select pad from dotted_probe as `e.x` where `e.x`.`x.v` = 1", "e_x.x.v", "x.v"},
		// No column has a dot: the alias stays as the user wrote it.
		{"select pad from plain_probe as `e_1.1` where `e_1.1`.v = 1", "e_1.1.v", "v"},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			stmt, err := mysql.ParseOne(ctx.GetContext(), tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			built, err := BuildPlan(ctx, stmt, false, nil)
			require.NoError(t, err)
			scans := 0
			for _, node := range built.GetQuery().Nodes {
				if node.NodeType != planpb.Node_TABLE_SCAN {
					continue
				}
				scans++
				require.Len(t, node.FilterList, 1)
				col := node.FilterList[0].GetF().Args[0].GetCol()
				require.Equal(t, tc.name, col.Name)
				table := ctx.tables[node.TableDef.Name]
				pos, ok := util.ResolveTableColumn(table, col.Name)
				require.True(t, ok)
				require.Equal(t, tc.column, table.Cols[pos].Name)
			}
			require.Equal(t, 1, scans)
		})
	}
}

// A filter of an Iceberg DELETE or UPDATE must keep its column when the scan
// gets the columns of the write target.
func TestIcebergDMLFilterKeepsDottedColumn(t *testing.T) {
	for _, tc := range []struct {
		sql, column string
	}{
		{"delete from gold_orders where `x.id` = 10", "x.id"},
		{"delete from gold_orders as `g.x` where `g.x`.id = 10", "id"},
		{"update gold_orders set balance = 1 where `x.id` = 10", "x.id"},
		{"update gold_orders as `g.x` set balance = 1 where `g.x`.id = 10", "id"},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			ctx := newIcebergTestCompilerContext(t, nil)
			for _, name := range []string{"balance", "x.id"} {
				ctx.tables["gold_orders"].Cols = append(ctx.tables["gold_orders"].Cols, &planpb.ColDef{
					Name:    name,
					Typ:     planpb.Type{Id: int32(types.T_int64), Width: 64, Table: "gold_orders"},
					Default: &planpb.Default{NullAbility: true},
				})
			}
			stmt, err := mysql.ParseOne(ctx.GetContext(), tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			built, err := BuildPlan(ctx, stmt, false, nil)
			require.NoError(t, err)
			scans := 0
			for _, node := range built.GetQuery().Nodes {
				if node.ExternScan == nil || node.ExternScan.Type != int32(planpb.ExternType_ICEBERG_TB) {
					continue
				}
				scans++
				require.NotEmpty(t, node.FilterList)
				pos := node.FilterList[0].GetF().Args[0].GetCol().ColPos
				require.Equal(t, tc.column, node.TableDef.Cols[pos].Name)
			}
			require.Equal(t, 1, scans)
		})
	}
}
