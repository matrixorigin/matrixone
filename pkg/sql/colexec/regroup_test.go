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

package colexec_test

import (
	"math"
	"math/rand/v2"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	sqlplan "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

var regroupTypes = []types.Type{
	types.New(types.T_varchar, 10, 0),
	types.New(types.T_char, 10, 0),
	types.New(types.T_decimal64, 15, 2),
	types.New(types.T_decimal64, 18, 0),
	types.New(types.T_decimal64, 9, 6),
	types.New(types.T_int32, 32, 0),
}

var regroupTexts = []string{"", " ", "a", "a ", "ab", "AIR", "AIR REG", "\x00", "Brand#12"}

// regroupExprs makes random expressions of the kinds that CanRegroupRows lists.
type regroupExprs struct {
	t    *testing.T
	proc *process.Process
	rnd  *rand.Rand
}

func (g *regroupExprs) column(i int) *plan.Expr {
	return &plan.Expr{Typ: regroupTypes[i].PlanType(), Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: int32(i)}}}
}

func (g *regroupExprs) call(name string, args ...*plan.Expr) *plan.Expr {
	expr, err := sqlplan.BindFuncExprImplByPlanExpr(g.proc.Ctx, name, args)
	require.NoError(g.t, err, name)
	return expr
}

func (g *regroupExprs) text() string { return regroupTexts[g.rnd.IntN(len(regroupTexts))] }

func (g *regroupExprs) decimal64(typ types.Type) types.Decimal64 {
	limit := int64(math.Pow10(int(typ.Width))) - 1
	switch g.rnd.IntN(4) {
	case 0:
		return types.Decimal64(limit)
	case 1:
		return types.Decimal64(-limit)
	case 2:
		return types.Decimal64(g.rnd.Int64N(3) - 1)
	}
	return types.Decimal64(g.rnd.Int64N(2*limit) - limit)
}

func (g *regroupExprs) literal(i int) *plan.Expr {
	typ := regroupTypes[i].PlanType()
	switch regroupTypes[i].Oid {
	case types.T_int32:
		expr := sqlplan.MakePlan2Int32ConstExprWithType(g.rnd.Int32N(20) - 10)
		return expr
	case types.T_decimal64:
		return sqlplan.MakePlan2Decimal64ExprWithType(g.decimal64(regroupTypes[i]), &typ)
	default:
		expr := sqlplan.MakePlan2StringConstExprWithType(g.text())
		expr.Typ = typ
		return expr
	}
}

func (g *regroupExprs) list(i int) *plan.Expr {
	mp := g.proc.Mp()
	vec := vector.NewVec(regroupTypes[i], mp)
	defer vec.Free(mp)
	n := 1 + g.rnd.IntN(4)
	for range n {
		require.NoError(g.t, vector.AppendBytes(vec, []byte(g.text()), g.rnd.IntN(10) == 0, mp))
	}
	data, err := vec.MarshalBinary()
	require.NoError(g.t, err)
	return &plan.Expr{Typ: regroupTypes[i].PlanType(), Expr: &plan.Expr_Vec{Vec: &plan.LiteralVec{Len: int32(n), Data: data}}}
}

func (g *regroupExprs) predicate(depth int) *plan.Expr {
	if depth > 0 && g.rnd.IntN(4) > 0 {
		return g.call([]string{"and", "or"}[g.rnd.IntN(2)], g.predicate(depth-1), g.predicate(depth-1))
	}
	text, number := g.rnd.IntN(2), 2+g.rnd.IntN(3)
	switch g.rnd.IntN(5) {
	case 0:
		return g.call("=", g.column(text), g.literal(text))
	case 1:
		in := g.call("in", g.column(text), g.list(text))
		in.GetF().Args[1].Typ = plan.Type{Id: int32(types.T_tuple)} // as in a query
		return in
	case 2:
		return g.call(">=", g.column(number), g.literal(number))
	case 3:
		return g.call("<=", g.column(number), g.literal(number))
	default:
		return g.call("between", g.column(5), g.literal(5), g.literal(5))
	}
}

func (g *regroupExprs) decimal(depth int) *plan.Expr {
	if depth > 0 {
		if g.rnd.IntN(2) == 0 {
			return g.call("-", sqlplan.MakePlan2Int64ConstExprWithType(g.rnd.Int64N(200)-100), g.column(2+g.rnd.IntN(3)))
		}
		return g.call([]string{"*", "-"}[g.rnd.IntN(2)], g.decimal(depth-1), g.decimal(depth-1))
	}
	return g.column(2 + g.rnd.IntN(3))
}

func (g *regroupExprs) batch(rows int) *batch.Batch {
	mp := g.proc.Mp()
	bat := batch.NewWithSize(len(regroupTypes))
	nulls := g.rnd.IntN(3) * 5 // in some batches there is no NULL
	for i, typ := range regroupTypes {
		vec := vector.NewVec(typ, mp)
		for range rows {
			null := g.rnd.IntN(20) < nulls
			var err error
			switch typ.Oid {
			case types.T_int32:
				err = vector.AppendFixed(vec, g.rnd.Int32N(20)-10, null, mp)
			case types.T_decimal64:
				err = vector.AppendFixed(vec, g.decimal64(typ), null, mp)
			default:
				err = vector.AppendBytes(vec, []byte(g.text()), null, mp)
			}
			require.NoError(g.t, err)
		}
		bat.Vecs[i] = vec
	}
	bat.SetRowCount(rows)
	return bat
}

// evalRows returns the value of each row as text.
func evalRows(t *testing.T, proc *process.Process, executor colexec.ExpressionExecutor, bat *batch.Batch) []string {
	t.Helper()
	vec, err := executor.Eval(proc, []*batch.Batch{bat}, nil)
	require.NoError(t, err)
	rows := make([]string, bat.RowCount())
	for i := range rows {
		if vec.IsNull(uint64(i)) {
			rows[i] = "NULL"
		} else {
			at := i
			if vec.IsConst() {
				at = 0
			}
			rows[i] = string(vec.GetRawBytesAt(at))
		}
	}
	return rows
}

// Expressions on the list give each row the same value in any batch, never fail and
// need no more memory than stated.
func TestCanRegroupRowsRandomExpressions(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	registry, err := mpool.NewAllocationAccountRegistry(1, 1024)
	require.NoError(t, err)
	account, err := registry.Open(1 << 30)
	require.NoError(t, err)
	counted, err := proc.Mp().WithAccount(account, mpool.AllocationOwnerSelection, 1, mpool.AllocationCapacityClassDefault)
	require.NoError(t, err)
	g := &regroupExprs{t: t, proc: proc, rnd: rand.New(rand.NewPCG(19, 3))}
	listed, refused := 0, 0
	for n := range 600 {
		var expr *plan.Expr
		if n%2 == 0 {
			expr = g.predicate(g.rnd.IntN(5))
		} else {
			expr = g.decimal(1 + g.rnd.IntN(2))
		}
		if !colexec.CanRegroupRows([]*plan.Expr{expr}) {
			require.Equal(t, 1, n%2, "%s", expr)
			refused++ // a product may be too long or too fine
			continue
		}
		listed++
		rows := 1 + g.rnd.IntN(300)
		if n%50 < 2 {
			rows = colexec.DefaultBatchSize
		}
		bat := g.batch(rows)
		one, err := colexec.NewExpressionExecutorsFromPlanExpressionsWithAllocation(proc, []*plan.Expr{expr}, counted)
		require.NoError(t, err)
		want := evalRows(t, proc, one[0], bat)
		require.LessOrEqual(t, account.Snapshot().Used, uint64(10<<20))
		many, err := colexec.NewExpressionExecutor(proc, expr)
		require.NoError(t, err)
		for range 3 {
			var got []string
			for from := 0; from < rows; {
				size := min(1+g.rnd.IntN(64), rows-from)
				part := batch.NewWithSize(len(bat.Vecs))
				for i, vec := range bat.Vecs {
					part.Vecs[i], err = vec.Window(from, from+size)
					require.NoError(t, err)
				}
				part.SetRowCount(size)
				got = append(got, evalRows(t, proc, many, part)...)
				from += size
			}
			require.Equal(t, want, got, "%s", expr)
		}
		one[0].Free()
		many.Free()
		bat.Clean(proc.Mp())
		require.Zero(t, account.Snapshot().Used)
	}
	require.Less(t, account.Snapshot().Peak, uint64(10<<20))
	t.Logf("listed %d, refused %d, peak %d bytes", listed, refused, account.Snapshot().Peak)
	require.Greater(t, listed, 350)
}

func TestCanRegroupRowsRefusesTheRest(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	g := &regroupExprs{t: t, proc: proc, rnd: rand.New(rand.NewPCG(1, 2))}
	s, amount, whole, fine, number := g.column(0), g.column(2), g.column(3), g.column(4), g.column(5)
	unicode := g.call("=", g.column(0), g.literal(0))
	unicode.GetF().Args[0].Typ.Charset = uint32(types.CharsetUTF8MB4UnicodeCI)
	positive := g.call("between", number, g.literal(5), g.literal(5))
	many := make([]*plan.Expr, 0, 65)
	for range 65 {
		many = append(many, positive)
	}
	require.True(t, colexec.CanRegroupRows(nil))
	require.True(t, colexec.CanRegroupRows(many[:64]))
	require.True(t, colexec.CanRegroupRows([]*plan.Expr{s, amount, g.literal(0)}))
	require.True(t, colexec.CanRegroupRows([]*plan.Expr{g.call("*", amount, g.call("-", sqlplan.MakePlan2Int64ConstExprWithType(1), amount))}))
	for name, exprs := range map[string][]*plan.Expr{
		"first row decides":  {g.call("prefix_eq", s, s)},
		"inside AND":         {g.call("and", positive, g.call("prefix_eq", s, s))},
		"large string":       {g.call("length", g.call("space", number))},
		"column = column":    {g.call("=", s, g.column(0))},
		"unicode collation":  {unicode},
		"random":             {g.call("rand")},
		"can overflow":       {g.call("*", g.call("*", whole, whole), whole)},
		"rounded":            {g.call("*", g.call("*", fine, fine), fine)},
		"division":           {g.call("/", amount, whole)},
		"integer arithmetic": {g.call("+", number, number)},
		"NOT":                {g.call("not", positive)},
		"many calls":         many,
		"one of two":         {positive, g.call("rand")},
	} {
		require.False(t, colexec.CanRegroupRows(exprs), name)
	}
}
