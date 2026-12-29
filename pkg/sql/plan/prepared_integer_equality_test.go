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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestPreparedIntegerEqualityDomains(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.SetPrepareParams(nil)
	for _, tc := range []struct {
		oid  types.T
		raw  string
		want equalityDomain
	}{
		{types.T_int8, "-128.0", decimalKey},
		{types.T_int8, "128.0", impossibleKey},
		{types.T_uint8, "-0.0000", decimalKey},
		{types.T_uint8, "-1.00", impossibleKey},
		{types.T_uint16, "65536.000", impossibleKey},
		{types.T_int32, "+00042.00", decimalKey},
		{types.T_int64, "-9223372036854775808.00", decimalKey},
		{types.T_int64, "9223372036854775808.00", impossibleKey},
		{types.T_int64, "9007199254740993.00000000000000000001", impossibleKey},
		{types.T_uint64, "18446744073709551615.00", decimalKey},
		{types.T_uint64, "18446744073709551616.00", impossibleKey},
		{types.T_int64, "42.00x", ordinaryKey},
	} {
		args := vector.NewVec(types.T_text.ToType())
		require.NoError(t, vector.AppendBytes(args, []byte(tc.raw), false, proc.Mp()))
		proc.SetOwnedPrepareParamsWithMeta(args, nil, []vector.PrepareParamKind{vector.PrepareParamDecimal})
		key := integerEquality{target: tc.oid}
		require.Equal(t, tc.want, key.classify(proc), tc.raw)
	}
}

func TestPreparedIntegerEqualityRebind(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.SetPrepareParams(nil)
	params := &tree.ParameterRange{First: 3, Count: 2}
	bind := func(value string, kind vector.PrepareParamKind) {
		args := vector.NewVec(types.T_text.ToType())
		require.NoError(t, vector.AppendBytes(args, []byte("7.25"), false, proc.Mp()))
		require.NoError(t, vector.AppendBytes(args, []byte(value), value == "", proc.Mp()))
		proc.SetOwnedPrepareParamsWithMeta(args, nil, []vector.PrepareParamKind{vector.PrepareParamDecimal, kind})
	}
	col := &Expr{Typ: Type{Id: int32(types.T_int64)}, Expr: &pb.Expr_Col{Col: &pb.ColRef{ColPos: 1}}}
	marker := &Expr{Typ: Type{Id: int32(types.T_text)}, Expr: &pb.Expr_P{P: &pb.ParamRef{Pos: 4}}}
	var keys PreparedIntegerEqualities
	ctx := WithPreparedIntegerEqualities(t.Context(), params, proc, &keys)
	bind("42.00", vector.PrepareParamDecimal)
	eq, err := BindFuncExprImplByPlanExpr(ctx, "=", []*Expr{marker, col})
	require.NoError(t, err)
	require.Len(t, keys, 1)
	require.Equal(t, decimalKey, keys[0].domain)
	require.NotNil(t, eq.GetF().Args[0].GetCol())
	require.Equal(t, col.Typ.Id, eq.GetF().Args[1].Typ.Id)
	bind("9007199254740993.000", vector.PrepareParamDecimal)
	require.False(t, keys.Changed(proc))
	bind("42.50", vector.PrepareParamDecimal)
	require.True(t, keys.Changed(proc))
	keys = nil
	impossible, err := BindFuncExprImplByPlanExpr(ctx, "=", []*Expr{col, marker})
	require.NoError(t, err)
	require.False(t, impossible.Typ.NotNullable)
	require.False(t, containsDynamicParam(impossible))
	bind("-42.99", vector.PrepareParamDecimal)
	require.False(t, keys.Changed(proc))
	bind("", vector.PrepareParamDecimal)
	require.True(t, keys.Changed(proc))
	bind("42.00", vector.PrepareParamNone)
	require.True(t, keys.Changed(proc))
	keys = nil
	cast, err := appendExplicitCastBeforeExpr(ctx, marker, col.Typ)
	require.NoError(t, err)
	_, err = BindFuncExprImplByPlanExpr(ctx, "=", []*Expr{col, cast})
	require.NoError(t, err)
	require.Empty(t, keys)
}

func TestPreparedIntegerEqualityRebuildKeepsDerivedNames(t *testing.T) {
	ctx := NewMockOptimizer(false).CurrentContext()
	stmts, err := mysql.Parse(t.Context(),
		"prepare other from select ?; prepare p from select d.`n_nationkey + 1` from (select n_nationkey+1 from nation where n_nationkey=?) d", 1)
	require.NoError(t, err)
	for _, stmt := range stmts {
		defer stmt.Free()
	}
	p := stmts[1].(*tree.PrepareStmt)
	require.Equal(t, 2, p.Parameters.First)
	original := tree.String(p.Stmt, dialect.MYSQL)
	proc := ctx.GetProcess()
	defer proc.SetPrepareParams(nil)
	for _, raw := range []string{"", "42.00", "42.50", "43.00"} {
		var keys PreparedIntegerEqualities
		args := vector.NewVec(types.T_text.ToType())
		require.NoError(t, vector.AppendBytes(args, []byte(raw), raw == "", proc.Mp()))
		proc.SetOwnedPrepareParamsWithMeta(args, nil, []vector.PrepareParamKind{vector.PrepareParamDecimal})
		ctx.SetContext(WithPreparedIntegerEqualities(t.Context(), p.Parameters, proc, &keys))
		planned, err := buildPrepare(p, ctx)
		require.NoError(t, err)
		require.Equal(t, []string{"n_nationkey + 1"}, planned.GetDcl().GetPrepare().Plan.GetQuery().Headings)
		require.Len(t, keys, 1)
		require.Zero(t, keys[0].slot)
		require.Equal(t, original, tree.String(p.Stmt, dialect.MYSQL))
	}
}

func TestPreparedIntegerEqualityKeepsLogicalContract(t *testing.T) {
	ctx := newOnlyFullGroupByTestOptimizer(t, "ONLY_FULL_GROUP_BY").CurrentContext()
	proc := ctx.GetProcess()
	defer proc.SetPrepareParams(nil)
	for _, tc := range []struct {
		query  string
		reject bool
	}{
		{"select deptno, count(*) from constraint_test.emp where ?=deptno and sal>0", false},
		{"select ename, count(*) from constraint_test.emp where empno=?", false},
		{"select empno=?, ?=deptno from constraint_test.emp", false},
		{"select deptno, count(*) from constraint_test.emp where deptno=? or sal>0", true},
		{"select deptno, count(*) from constraint_test.emp where not (deptno=?)", true},
	} {
		t.Run(tc.query, func(t *testing.T) {
			stmts, err := mysql.Parse(t.Context(), "prepare p from "+tc.query, 1)
			require.NoError(t, err)
			defer stmts[0].Free()
			p := stmts[0].(*tree.PrepareStmt)
			for _, raw := range []string{"", "1.00", "1.50", "9223372036854775808", "", "2.00"} {
				args := vector.NewVec(types.T_text.ToType())
				kinds := make([]vector.PrepareParamKind, p.Parameters.Count)
				for i := range kinds {
					require.NoError(t, vector.AppendBytes(args, []byte(raw), raw == "", proc.Mp()))
					kinds[i] = vector.PrepareParamDecimal
				}
				proc.SetOwnedPrepareParamsWithMeta(args, nil, kinds)
				ctx.SetContext(WithPreparedIntegerEqualities(t.Context(), p.Parameters, proc, nil))
				planned, err := buildPrepare(p, ctx)
				if tc.reject {
					require.ErrorContains(t, err, "GROUP BY")
					continue
				}
				require.NoError(t, err, raw)
				if p.Parameters.Count == 2 {
					cols := GetResultColumnsFromPlan(planned.GetDcl().GetPrepare().Plan)
					require.Len(t, cols, 2)
					for _, col := range cols {
						require.False(t, col.Typ.NotNullable, raw)
					}
				}
			}
		})
	}
}
