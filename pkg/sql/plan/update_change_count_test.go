// Copyright 2026 Matrix Origin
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
	"maps"
	"math"
	"slices"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/geo"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

type clientUpdateContext struct{ CompilerContext }

func (clientUpdateContext) ClientUpdateCounts() bool { return true }

func TestUpdateChangeCountProjection(t *testing.T) {
	ctx := NewMockCompilerContext(true)
	// Repeated target roles resolve assignments via Name2ColIndex.
	nation := ctx.tables["nation"]
	nation.Name2ColIndex = make(map[string]int32, len(nation.Cols))
	for i, col := range nation.Cols {
		nation.Name2ColIndex[col.Name] = int32(i)
	}
	for _, tc := range []struct {
		sql            string
		wantLockOwners int
		wantSinkOwners int
		wantLockTable  string
	}{
		{
			sql:            "update nation set n_name='X',n_regionkey=7 where n_nationkey=1",
			wantLockOwners: 1,
			wantLockTable:  "nation",
		},
		{
			sql:            "update nation set n_regionkey=n_regionkey",
			wantLockOwners: 1,
			wantLockTable:  "nation",
		},
		{
			sql:            "update nation set n_name = region.r_name from region where n_regionkey = r_regionkey",
			wantLockOwners: 1,
			wantLockTable:  "nation",
		},
		{
			sql:            "update nation, region set nation.n_name = region.r_name where nation.n_regionkey = region.r_regionkey",
			wantLockOwners: 1,
			wantLockTable:  "nation",
		},
		{
			sql:            "update region, nation set nation.n_name = region.r_name where nation.n_regionkey = region.r_regionkey",
			wantLockOwners: 1,
			wantLockTable:  "nation",
		},
		{
			sql:            "update nation n join region r on n.n_regionkey=r.r_regionkey set r.r_name=r.r_name",
			wantLockOwners: 1,
		},
		{
			sql:            "update nation n join region r on n.n_regionkey=r.r_regionkey set n.n_name=n.n_name,r.r_name=r.r_name",
			wantLockOwners: 2,
		},
		{
			sql:            "update nation n left join region r on n.n_regionkey=r.r_regionkey set n.n_name='X',r.r_name=r.r_name",
			wantLockOwners: 2,
		},
		{
			sql:            "update nation x join nation y on x.n_nationkey=y.n_nationkey set x.n_regionkey=x.n_regionkey,y.n_name=y.n_name",
			wantLockOwners: 1,
			wantSinkOwners: 1,
		},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			stmt, err := parsers.ParseOne(ctx.GetContext(), dialect.MYSQL, tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			p, err := BuildPlan(clientUpdateContext{ctx}, stmt, false)
			require.NoError(t, err)
			lockOwners, sinkOwners := 0, 0
			for _, node := range p.GetQuery().Nodes {
				if node.UpdateCountCtx == nil {
					continue
				}
				switch node.NodeType {
				case planpb.Node_SINK:
					sinkOwners++
				case planpb.Node_LOCK_OP:
					lockOwners++
					col := int(node.UpdateCountCtx.Column)
					require.Less(t, col, len(node.ProjectList))
					require.Equal(t, int32(types.T_uint64), node.ProjectList[col].Typ.Id)
					if tc.wantLockTable != "" {
						if node.TableDef != nil {
							require.Equal(t, tc.wantLockTable, node.TableDef.Name)
						} else {
							require.NotEmpty(t, node.LockTargets)
							require.Equal(t, ctx.tables[tc.wantLockTable].TblId, node.LockTargets[0].TableId)
						}
					}
					if node.TableDef != nil {
						continue // MULTI_UPDATE reads explicit ColRefs.
					}
					// Legacy positional writers must see exactly the OLD and SET slots.
					parent := slices.IndexFunc(p.GetQuery().Nodes, func(n *Node) bool {
						return slices.Contains(n.Children, node.NodeId)
					})
					require.GreaterOrEqual(t, parent, 0)
					project := p.GetQuery().Nodes[parent].ProjectList
					require.Len(t, project, col)
					for i, expr := range project {
						require.NotNil(t, expr.GetCol())
						require.Equal(t, int32(i), expr.GetCol().ColPos)
						require.Equal(t, node.ProjectList[i].Typ, expr.Typ)
					}
				}
			}
			require.Equal(t, tc.wantLockOwners, lockOwners)
			require.Equal(t, tc.wantSinkOwners, sinkOwners)
		})
	}
}

func TestInternalUpdateKeepsMatchedCount(t *testing.T) {
	ctx := NewMockCompilerContext(true)
	nation := ctx.tables["nation"]
	nation.Name2ColIndex = make(map[string]int32, len(nation.Cols))
	for i, col := range nation.Cols {
		nation.Name2ColIndex[col.Name] = int32(i)
	}
	for _, sql := range []string{
		"update nation set n_regionkey=n_regionkey",
		"update nation, region set nation.n_name = region.r_name where nation.n_regionkey = region.r_regionkey",
		"update nation n join region r on n.n_regionkey=r.r_regionkey set r.r_name=r.r_name",
		"update nation n join region r on n.n_regionkey=r.r_regionkey set n.n_name=n.n_name,r.r_name=r.r_name",
		"update nation x join nation y on x.n_nationkey=y.n_nationkey set x.n_regionkey=x.n_regionkey,y.n_name=y.n_name",
	} {
		t.Run(sql, func(t *testing.T) {
			stmt, err := parsers.ParseOne(ctx.GetContext(), dialect.MYSQL, sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			p, err := BuildPlan(ctx, stmt, false)
			require.NoError(t, err)
			for _, node := range p.GetQuery().Nodes {
				if node.NodeType == planpb.Node_LOCK_OP {
					require.Nil(t, node.UpdateCountCtx)
				}
			}
		})
	}
}

func TestShouldCountClientUpdateChangesSkipsSystemSchemas(t *testing.T) {
	ctx := clientUpdateContext{NewMockCompilerContext(true)}
	require.True(t, shouldCountClientUpdateChanges(ctx, []*ObjectRef{{SchemaName: "app_db", ObjName: "a"}}))
	require.False(t, shouldCountClientUpdateChanges(ctx, []*ObjectRef{{SchemaName: catalog.MO_CATALOG, ObjName: "t"}}))
	require.False(t, shouldCountClientUpdateChanges(ctx, []*ObjectRef{{SchemaName: "app_db", ObjName: "a"}, {SchemaName: catalog.MOTaskDB, ObjName: "sys_async_task"}}))
	require.False(t, shouldCountClientUpdateChanges(NewMockCompilerContext(true), []*ObjectRef{{SchemaName: "app_db", ObjName: "a"}}))
}

func TestUpdateChangeCountGeometry(t *testing.T) {
	for _, typ := range []types.T{types.T_geometry, types.T_geometry32} {
		t.Run(typ.String(), func(t *testing.T) {
			ctx := NewMockCompilerContext(true)
			for _, col := range ctx.tables["nation"].Cols {
				if col.Name == "n_comment" {
					col.Typ = makeSimplePlan2Type(typ)
				}
			}
			stmt, err := parsers.ParseOne(ctx.GetContext(), dialect.MYSQL,
				"update nation set n_comment=st_geomfromtext('POINT(1 2)') where n_nationkey=1", 1)
			require.NoError(t, err)
			defer stmt.Free()
			p, err := BuildPlan(clientUpdateContext{ctx}, stmt, false)
			require.NoError(t, err)
			owners := 0
			for _, node := range p.GetQuery().Nodes {
				if node.NodeType == planpb.Node_LOCK_OP && node.UpdateCountCtx != nil {
					owners++
				}
			}
			require.Equal(t, 1, owners)
		})
	}
}

func TestUpdateStoredChangeWeightAllTypes(t *testing.T) {
	builder := NewQueryBuilder(planpb.Query_UPDATE, NewMockCompilerContext(true), false, true)
	for _, oid := range slices.Compact(slices.Sorted(maps.Values(types.Types))) {
		if oid == types.T_interval || oid == types.T_TS || oid == types.T_Blockid {
			continue // expression-only or internal storage types
		}
		t.Run(oid.String(), func(t *testing.T) {
			typ := Type{Id: int32(oid)}
			table := &TableDef{Cols: []*ColDef{{Name: "v", Typ: typ}}}
			weight, err := builder.updateChangeWeight(table, []*Expr{{Typ: typ}, {Typ: typ}}, 0,
				func(int, string) (int32, int32, bool) { return 0, 1, true })
			require.NoError(t, err)
			require.NotNil(t, weight)
			require.Equal(t, int32(types.T_uint64), weight.Typ.Id)

			if !isGeometryPlanType(&typ) {
				return
			}
			encode := geo.WriteWKB
			if oid == types.T_geometry32 {
				encode = geo.WriteWKBFloat32
			}
			a, err := geo.ParseWKT("POINT(1 2)")
			require.NoError(t, err)
			b, err := geo.ParseWKT("POINT(1 9)")
			require.NoError(t, err)
			old, changed := encode(a), encode(b)
			proc := testutil.NewProcess(t)
			defer proc.Free()
			input := batch.NewWithSize(2)
			defer input.Clean(proc.Mp())
			for i, values := range [][][]byte{
				{old, old, old, nil, nil},
				{old, changed, nil, old, nil},
			} {
				input.Vecs[i] = vector.NewVec(oid.ToType())
				for _, value := range values {
					require.NoError(t, vector.AppendBytes(input.Vecs[i], value, value == nil, proc.Mp()))
				}
			}
			input.SetRowCount(5)
			exec, err := colexec.NewExpressionExecutor(proc, weight)
			require.NoError(t, err)
			defer exec.Free()
			out, err := exec.Eval(proc, []*batch.Batch{input}, nil)
			require.NoError(t, err)
			require.False(t, out.GetNulls().Any())
			require.Equal(t, []uint64{0, 1, 1, 1, 0}, vector.MustFixedColWithTypeCheck[uint64](out))
		})
	}
}

func TestUpdateJSONStoredEquality(t *testing.T) {
	builder := NewQueryBuilder(planpb.Query_UPDATE, NewMockCompilerContext(true), false, true)
	typ := makeSimplePlan2Type(types.T_json)
	table := &TableDef{Cols: []*ColDef{{Name: "j", Typ: typ}}}
	weight, err := builder.updateChangeWeight(table, []*Expr{{Typ: typ}, {Typ: typ}}, 0,
		func(int, string) (int32, int32, bool) { return 0, 1, true })
	require.NoError(t, err)
	sqlEqual, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "<=>", []*Expr{
		GetColExpr(typ, 0, 0), GetColExpr(typ, 0, 1),
	})
	require.NoError(t, err)

	// Empty input denotes SQL NULL. JSON null is a stored value.
	cases := []struct {
		old, next string
		changed   uint64
		equal     bool
	}{
		{"1", "1.0", 1, true},
		{"1.0", "1", 1, true},
		{`{"a":[1]}`, `{"a":[1.0]}`, 1, true},
		{`[{"a":1.0}]`, `[{"a":1}]`, 1, true},
		{`{"a":1.0,"b":2}`, `{ "b":2, "a":1.00 }`, 0, true},
		{"1", "2", 1, false},
		{"null", "null", 0, true},
		{"null", "", 1, false},
		{"", "null", 1, false},
		{"", "", 0, true},
	}
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	input := batch.NewWithSize(2)
	t.Cleanup(func() { input.Clean(proc.Mp()) })
	for i := range input.Vecs {
		input.Vecs[i] = vector.NewVec(types.T_json.ToType())
	}
	for _, tc := range cases {
		for col, doc := range []string{tc.old, tc.next} {
			var raw []byte
			if doc != "" {
				value, err := types.ParseStringToByteJson(doc)
				require.NoError(t, err)
				raw, err = types.EncodeJson(value)
				require.NoError(t, err)
			}
			require.NoError(t, vector.AppendBytes(input.Vecs[col], raw, doc == "", proc.Mp()))
		}
	}
	input.SetRowCount(len(cases))
	eval := func(expr *Expr) *vector.Vector {
		exec, err := colexec.NewExpressionExecutor(proc, expr)
		require.NoError(t, err)
		t.Cleanup(exec.Free)
		out, err := exec.Eval(proc, []*batch.Batch{input}, nil)
		require.NoError(t, err)
		require.False(t, out.GetNulls().Any())
		return out
	}
	changes := vector.MustFixedColWithTypeCheck[uint64](eval(weight))
	equalities := vector.MustFixedColWithTypeCheck[bool](eval(sqlEqual))
	for i, tc := range cases {
		require.Equal(t, tc.changed, changes[i], "stored change for %q -> %q", tc.old, tc.next)
		require.Equal(t, tc.equal, equalities[i], "SQL equality for %q -> %q", tc.old, tc.next)
	}
}

func TestUpdateChangeCountFloatSignedZero(t *testing.T) {
	builder := NewQueryBuilder(planpb.Query_UPDATE, NewMockCompilerContext(true), false, true)
	evalFloat32 := func(t *testing.T) {
		typ := makeSimplePlan2Type(types.T_float32)
		table := &TableDef{Cols: []*ColDef{{Name: "v", Typ: typ}}}
		weight, err := builder.updateChangeWeight(table, []*Expr{{Typ: typ}, {Typ: typ}}, 0,
			func(int, string) (int32, int32, bool) { return 0, 1, true })
		require.NoError(t, err)
		require.NotNil(t, weight)

		negZero := float32(math.Copysign(0, -1))
		posZero := float32(0)
		oldVals := []float32{posZero, negZero, negZero, posZero, 1.5, 1.5, 0, 0, negZero}
		newVals := []float32{posZero, negZero, posZero, negZero, 1.5, -1.5, 0, negZero, 0}
		oldNulls := []bool{false, false, false, false, false, false, true, true, false}
		newNulls := []bool{false, false, false, false, false, false, true, false, true}

		proc := testutil.NewProcess(t)
		defer proc.Free()
		input := batch.NewWithSize(2)
		defer input.Clean(proc.Mp())
		input.Vecs[0] = vector.NewVec(types.T_float32.ToType())
		input.Vecs[1] = vector.NewVec(types.T_float32.ToType())
		for i := range oldVals {
			require.NoError(t, vector.AppendFixed(input.Vecs[0], oldVals[i], oldNulls[i], proc.Mp()))
			require.NoError(t, vector.AppendFixed(input.Vecs[1], newVals[i], newNulls[i], proc.Mp()))
		}
		input.SetRowCount(len(oldVals))

		exec, err := colexec.NewExpressionExecutor(proc, weight)
		require.NoError(t, err)
		defer exec.Free()
		out, err := exec.Eval(proc, []*batch.Batch{input}, nil)
		require.NoError(t, err)
		require.False(t, out.GetNulls().Any())
		require.Equal(t, []uint64{0, 0, 1, 1, 0, 1, 0, 1, 1}, vector.MustFixedColWithTypeCheck[uint64](out))

		// SQL <=> itself must keep treating -0.0 and +0.0 as numerically equal.
		sqlEq, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "<=>", []*Expr{
			GetColExpr(typ, 0, 0), GetColExpr(typ, 0, 1),
		})
		require.NoError(t, err)
		eqExec, err := colexec.NewExpressionExecutor(proc, sqlEq)
		require.NoError(t, err)
		defer eqExec.Free()
		eqOut, err := eqExec.Eval(proc, []*batch.Batch{input}, nil)
		require.NoError(t, err)
		require.Equal(t, []bool{true, true, true, true, true, false, true, false, false},
			vector.MustFixedColWithTypeCheck[bool](eqOut))
	}

	evalFloat64 := func(t *testing.T) {
		typ := makeSimplePlan2Type(types.T_float64)
		table := &TableDef{Cols: []*ColDef{{Name: "v", Typ: typ}}}
		weight, err := builder.updateChangeWeight(table, []*Expr{{Typ: typ}, {Typ: typ}}, 0,
			func(int, string) (int32, int32, bool) { return 0, 1, true })
		require.NoError(t, err)
		require.NotNil(t, weight)

		negZero := math.Copysign(0, -1)
		posZero := float64(0)
		oldVals := []float64{posZero, negZero, negZero, posZero, 2.25, 2.25, 0, 0, negZero}
		newVals := []float64{posZero, negZero, posZero, negZero, 2.25, -2.25, 0, negZero, 0}
		oldNulls := []bool{false, false, false, false, false, false, true, true, false}
		newNulls := []bool{false, false, false, false, false, false, true, false, true}

		proc := testutil.NewProcess(t)
		defer proc.Free()
		input := batch.NewWithSize(2)
		defer input.Clean(proc.Mp())
		input.Vecs[0] = vector.NewVec(types.T_float64.ToType())
		input.Vecs[1] = vector.NewVec(types.T_float64.ToType())
		for i := range oldVals {
			require.NoError(t, vector.AppendFixed(input.Vecs[0], oldVals[i], oldNulls[i], proc.Mp()))
			require.NoError(t, vector.AppendFixed(input.Vecs[1], newVals[i], newNulls[i], proc.Mp()))
		}
		input.SetRowCount(len(oldVals))

		exec, err := colexec.NewExpressionExecutor(proc, weight)
		require.NoError(t, err)
		defer exec.Free()
		out, err := exec.Eval(proc, []*batch.Batch{input}, nil)
		require.NoError(t, err)
		require.False(t, out.GetNulls().Any())
		require.Equal(t, []uint64{0, 0, 1, 1, 0, 1, 0, 1, 1}, vector.MustFixedColWithTypeCheck[uint64](out))

		sqlEq, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "<=>", []*Expr{
			GetColExpr(typ, 0, 0), GetColExpr(typ, 0, 1),
		})
		require.NoError(t, err)
		eqExec, err := colexec.NewExpressionExecutor(proc, sqlEq)
		require.NoError(t, err)
		defer eqExec.Free()
		eqOut, err := eqExec.Eval(proc, []*batch.Batch{input}, nil)
		require.NoError(t, err)
		require.Equal(t, []bool{true, true, true, true, true, false, true, false, false},
			vector.MustFixedColWithTypeCheck[bool](eqOut))
	}

	t.Run("FLOAT", evalFloat32)
	t.Run("DOUBLE", evalFloat64)
}

// Counting changed rows compares the old value of each assigned column, so
// the scan must read it. Without counting, an assigned column is pruned.
func TestUpdateChangeCountReadsAssignedColumn(t *testing.T) {
	ctx := NewMockCompilerContext(true)
	scanReads := func(c CompilerContext, col string) bool {
		stmt, err := parsers.ParseOne(ctx.GetContext(), dialect.MYSQL,
			"update nation set n_comment='1' where n_nationkey=1", 1)
		require.NoError(t, err)
		defer stmt.Free()
		p, err := BuildPlan(c, stmt, false)
		require.NoError(t, err)
		for _, node := range p.GetQuery().Nodes {
			if node.NodeType != planpb.Node_TABLE_SCAN || node.TableDef.Name != "nation" {
				continue
			}
			for _, def := range node.TableDef.Cols {
				if def.Name == col {
					return true
				}
			}
		}
		return false
	}
	require.False(t, scanReads(ctx, "n_comment"))
	require.True(t, scanReads(clientUpdateContext{ctx}, "n_comment"))
	for _, col := range ctx.tables["nation"].Cols {
		if col.Name == "n_comment" {
			col.Typ = makeSimplePlan2Type(types.T_json)
		}
	}
	require.False(t, scanReads(ctx, "n_comment"))
	require.True(t, scanReads(clientUpdateContext{ctx}, "n_comment"))
}
