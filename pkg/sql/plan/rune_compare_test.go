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
	"bytes"
	"math/rand"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

// scanFilters returns the filters of the plan's scan of table.
func scanFilters(t *testing.T, p *Plan, table string) []*plan.Expr {
	for _, node := range p.GetQuery().GetNodes() {
		if node.NodeType == plan.Node_TABLE_SCAN && node.TableDef.GetName() == table {
			return node.FilterList
		}
	}
	t.Fatalf("no scan of %s", table)
	return nil
}

// funcArgs returns the name and arguments of a function expression.
func funcArgs(t *testing.T, e *plan.Expr) (string, []*plan.Expr) {
	f := e.GetF()
	require.NotNil(t, f, e.String())
	return f.Func.ObjName, f.Args
}

// isBareRuneColumn reports whether e is a column of RuneX type oid, with no
// cast around it.
func isBareRuneColumn(e *plan.Expr, oid types.T) bool {
	return e.GetCol() != nil && types.T(e.Typ.Id) == oid
}

// TestRuneComparisonBindsNatively: a RuneX column compared with a literal
// it can hold binds as RuneX op RuneX, the literal packed and the column not
// cast (D6), for every comparison operator and IN.
func TestRuneComparisonBindsNatively(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	for _, c := range []struct {
		where string
		col   types.T
		op    string
	}{
		{"c1 = 'R'", types.T_rune1, "="},
		{"'R' = c1", types.T_rune1, "="},
		{"c1 = 'R  '", types.T_rune1, "="}, // CHAR: trailing spaces ignored
		{"c1 <> 'R'", types.T_rune1, "<>"},
		{"c1 != 'R'", types.T_rune1, "<>"},
		{"c1 < 'R'", types.T_rune1, "<"},
		{"c1 <= 'é'", types.T_rune1, "<="},
		{"c1 > 'R'", types.T_rune1, ">"},
		{"c1 >= 'R'", types.T_rune1, ">="},
		{"c1 <=> 'R'", types.T_rune1, "<=>"},
		{"v1 = 'R'", types.T_rune1, "="},
		{"c3 = 'ab'", types.T_rune3, "="},
		{"c3 = '中文字'", types.T_rune3, "="},
		{"c3 = 'a\\0'", types.T_rune3, "="}, // a NUL is a character like any other
		{"c3 < '\\0'", types.T_rune3, "<"},
		{"c1 in ('A', 'R', 'N')", types.T_rune1, "in"},
		{"c1 not in ('A', 'R')", types.T_rune1, "not_in"},
	} {
		p, err := runOneStmt(mock, t, "select r_id from runes where "+c.where)
		require.NoError(t, err, c.where)
		filters := scanFilters(t, p, "runes")
		require.Len(t, filters, 1, c.where)
		name, args := funcArgs(t, filters[0])
		require.Equal(t, c.op, name, c.where)
		col, other := args[0], args[1]
		if !isBareRuneColumn(col, c.col) {
			col, other = other, col
		}
		require.True(t, isBareRuneColumn(col, c.col), "%s: column is cast: %s", c.where, filters[0])
		if list := other.GetList(); list != nil {
			for _, item := range list.List {
				require.Equal(t, int32(c.col), item.Typ.Id, c.where)
			}
		} else {
			require.Equal(t, int32(c.col), other.Typ.Id, c.where)
		}
	}
}

// TestRuneComparisonPromotes: a literal a RuneX cannot hold, a VARCHAR
// column, or a RuneX of the other kind compares as CHAR(N) / VARCHAR(N).
func TestRuneComparisonPromotes(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	for _, where := range []string{
		"c1 = s",
		"c1 = v1",
		"c3 < 'ab cd'", // a CHAR prefix that ends with a space
	} {
		p, err := runOneStmt(mock, t, "select r_id from runes where "+where)
		require.NoError(t, err, where)
		filters := scanFilters(t, p, "runes")
		require.Len(t, filters, 1, where)
		_, args := funcArgs(t, filters[0])
		for _, a := range args {
			require.False(t, types.T(a.Typ.Id).IsRune(), "%s: %s", where, filters[0])
		}
	}
	// two RuneX of one kind compare natively, the narrower widened
	p, err := runOneStmt(mock, t, "select r_id from runes where c1 = c3")
	require.NoError(t, err)
	_, args := funcArgs(t, scanFilters(t, p, "runes")[0])
	for _, a := range args {
		require.Equal(t, int32(types.T_rune3), a.Typ.Id)
	}
	require.True(t, isBareRuneColumn(args[1], types.T_rune3))
}

// TestRuneAggregatesBindNatively: MIN, MAX, ANY_VALUE and COUNT take a
// RuneX argument as it is, and MIN / MAX return it.
func TestRuneAggregatesBindNatively(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	p, err := runOneStmt(mock, t, "select min(c1), max(c3), any_value(v1), count(c1), count(distinct c1) from runes group by c1, v1")
	require.NoError(t, err)
	found := 0
	for _, node := range p.GetQuery().GetNodes() {
		if node.NodeType != plan.Node_AGG {
			continue
		}
		for _, g := range node.GroupBy {
			require.True(t, types.T(g.Typ.Id).IsRune(), "group key is cast: %s", g)
			require.NotNil(t, g.GetCol(), "group key is cast: %s", g)
		}
		for _, a := range node.AggList {
			name, args := funcArgs(t, a)
			require.NotNil(t, args[0].GetCol(), "%s argument is cast: %s", name, a)
			if !strings.HasPrefix(name, "count") {
				require.True(t, types.T(a.Typ.Id).IsRune(), "%s", a)
			}
			found++
		}
	}
	require.Equal(t, 5, found)
}

// TestRuneOverlongLiteralRewrite: a comparison of a RuneX with a literal
// longer than X binds as a native RuneX comparison with a literal it holds,
// or as a constant.
func TestRuneOverlongLiteralRewrite(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	for _, c := range []struct {
		where, op, lit string
	}{
		{"c1 = 'RR'", "<", ""},
		{"'RR' = c1", "<", ""},
		{"c1 <> 'RR'", ">=", ""},
		{"c1 != 'RR'", ">=", ""},
		{"c1 < 'RR'", "<=", "R"},
		{"c1 <= 'RR'", "<=", "R"},
		{"c1 > 'RR'", ">", "R"},
		{"c1 >= 'RR'", ">", "R"},
		{"'RR' > c1", "<=", "R"},
		{"c3 < 'ab中d'", "<=", "ab中"},
		{"c3 >= 'abcd  '", ">", "abc"},
		{"v1 > 'a '", ">", "a"},
	} {
		p, err := runOneStmt(mock, t, "select r_id from runes where "+c.where)
		require.NoError(t, err, c.where)
		filters := scanFilters(t, p, "runes")
		require.Len(t, filters, 1, c.where)
		name, args := funcArgs(t, filters[0])
		require.Equal(t, c.op, name, c.where)
		require.NotNil(t, args[0].GetCol(), "%s: %s", c.where, filters[0])
		require.True(t, types.T(args[0].Typ.Id).IsRune(), c.where)
		require.Equal(t, args[0].Typ.Id, args[1].Typ.Id, c.where)
		lit := args[1]
		if f := lit.GetF(); f != nil { // a cast of the literal, not folded
			lit = f.Args[0]
		}
		require.Equal(t, c.lit, lit.GetLit().GetSval(), c.where)
	}
	// <=> with a literal a RuneX cannot hold is false
	p, err := runOneStmt(mock, t, "select c1 <=> 'RR' from runes")
	require.NoError(t, err)
	for _, node := range p.GetQuery().GetNodes() {
		if node.NodeType == plan.Node_PROJECT {
			for _, e := range node.ProjectList {
				if lit := e.GetLit(); lit != nil {
					require.False(t, lit.GetBval())
				}
			}
		}
	}
}

// TestRuneOverlongRewriteIsExact: on random values and literals, r op L
// equals the rewritten comparison, both evaluated as bytewise comparisons
// of the text (CHAR: with trailing spaces dropped).
func TestRuneOverlongRewriteIsExact(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	alphabet := []rune{'\t', ' ', 'a', 'b', 'é', '中', 0x10ffff}
	random := func(n int) string {
		rs := make([]rune, n)
		for i := range rs {
			rs[i] = alphabet[rng.Intn(len(alphabet))]
		}
		return string(rs)
	}
	holds := map[string]func(c int) bool{
		"=": func(c int) bool { return c == 0 }, "<>": func(c int) bool { return c != 0 },
		"<": func(c int) bool { return c < 0 }, "<=": func(c int) bool { return c <= 0 },
		">": func(c int) bool { return c > 0 }, ">=": func(c int) bool { return c >= 0 },
		"<=>": func(c int) bool { return c == 0 },
	}
	checked := 0
	for x := 1; x <= types.MaxRuneLen; x++ {
		for _, varchar := range []bool{false, true} {
			rt, _ := types.NewRuneType(int32(x), varchar, types.CharsetLegacy)
			col := &Expr{Typ: makePlan2Type(&rt), Expr: &plan.Expr_Col{Col: &plan.ColRef{}}}
			for i := 0; i < 300; i++ {
				v := random(rng.Intn(x + 1))
				l := random(x + 1 + rng.Intn(3))
				if !varchar {
					v = strings.TrimRight(v, " ")
				}
				for op, pred := range holds {
					name, args, folded, ok := rewriteRuneOverlongComparison(op, []*Expr{col, makePlan2StringConstExprWithType(l)})
					trimmed := l
					if !varchar {
						trimmed = strings.TrimRight(l, " ")
					}
					if len([]rune(trimmed)) <= x {
						require.False(t, ok, "%q fits", l)
						continue
					}
					if !ok {
						// only a CHAR prefix ending with a space is left as it is
						require.False(t, varchar)
						continue
					}
					want := pred(bytes.Compare([]byte(v), []byte(trimmed)))
					var got bool
					if folded != nil {
						got = folded.GetLit().GetBval()
					} else {
						p := args[1].GetLit().GetSval()
						require.LessOrEqual(t, len([]rune(p)), x)
						got = holds[name](bytes.Compare([]byte(v), []byte(p)))
					}
					require.Equal(t, want, got, "%s %q %s %q -> %s", rt.Oid, v, op, l, name)
					checked++
				}
			}
		}
	}
	require.Greater(t, checked, 5000)
}

// castsRuneColumn reports whether e casts a RuneX column anywhere.
func castsRuneColumn(e *plan.Expr) bool {
	f := e.GetF()
	if f == nil {
		return false
	}
	if f.Func.ObjName == "cast" && f.Args[0].GetCol() != nil && types.T(f.Args[0].Typ.Id).IsRune() {
		return true
	}
	for _, a := range f.Args {
		if castsRuneColumn(a) {
			return true
		}
	}
	return false
}

// TestRuneInListWithOverlongItem: an IN list item a RuneX cannot hold does
// not make the column a string.
func TestRuneInListWithOverlongItem(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	for _, where := range []string{
		"c1 in ('A', 'RR', 'N')",
		"c1 not in ('A', 'RR', 'N')",
		"c1 in ('RR')",
	} {
		p, err := runOneStmt(mock, t, "select r_id from runes where "+where)
		require.NoError(t, err, where)
		for _, f := range scanFilters(t, p, "runes") {
			require.False(t, castsRuneColumn(f), "%s: %s", where, f)
		}
	}
}

// TestRuneGroupConcatOrderKey: GROUP_CONCAT ordered by a RuneX column, alone
// or as the concatenated value, binds, sorting the CHAR / VARCHAR the column
// stands for.
func TestRuneGroupConcatOrderKey(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	for _, sql := range []string{
		"select group_concat(r_id order by c3) from runes",
		"select group_concat(c1 order by c1 desc, r_id) from runes",
		"select group_concat(c3 order by 1) from runes",
	} {
		_, err := runOneStmt(mock, t, sql)
		require.NoError(t, err, sql)
	}
}

// TestRuneLiteralPredicateIsTotal: a RuneX column compared natively with a
// literal it holds cannot fail, so a scan may skip the predicate on rows a
// runtime filter rejects; comparisons through a CHAR / VARCHAR promotion are
// not proven.
func TestRuneLiteralPredicateIsTotal(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	for _, c := range []struct {
		where string
		total bool
	}{
		{"c1 = 'R'", true},
		{"'R' = c1", true},
		{"c1 <> 'R'", true},
		{"c1 < 'é'", true},
		{"c1 >= 'R'", true},
		{"v1 = 'R'", true},
		{"c3 = '中文字'", true},
		{"c3 = 'a\\0'", true},
		{"c1 = 'RR'", true}, // rewritten to c1 < ''
		{"c3 < 'ab中d'", true},
		{"c1 = c3", false}, // a column widened to RUNE3 is not proven
		{"c1 = s", false},
		{"c1 = v1", false},
	} {
		p, err := runOneStmt(mock, t, "select r_id from runes where "+c.where)
		require.NoError(t, err, c.where)
		filters := scanFilters(t, p, "runes")
		require.Len(t, filters, 1, c.where)
		require.Equal(t, c.total, LocalDomainPredicatesAreTotal(filters), "%s: %s", c.where, filters[0])
	}
}

func TestRuneLiteralCastIsTotal(t *testing.T) {
	rune2 := plan.Type{Id: int32(types.T_rune2), Width: 2}
	lit := func(oid types.T, s string) *plan.Expr {
		return &plan.Expr{Typ: plan.Type{Id: int32(oid), Width: 8},
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Sval{Sval: s}}}}
	}
	require.True(t, runeLiteralCastIsTotal(lit(types.T_varchar, "ab"), rune2))
	require.True(t, runeLiteralCastIsTotal(lit(types.T_char, "中"), rune2))
	require.True(t, runeLiteralCastIsTotal(lit(types.T_varchar, ""), rune2))
	require.False(t, runeLiteralCastIsTotal(lit(types.T_varchar, "abc"), rune2), "wider than N")
	require.False(t, runeLiteralCastIsTotal(lit(types.T_varchar, "ab"),
		plan.Type{Id: int32(types.T_rune1), Width: 2}), "more code points than slots")
	require.False(t, runeLiteralCastIsTotal(lit(types.T_varchar, "\xff"), rune2), "invalid UTF-8")
	require.False(t, runeLiteralCastIsTotal(lit(types.T_int64, "1"), rune2), "not a string")
	bin := lit(types.T_varchar, "a")
	bin.Typ.Charset = uint32(types.CharsetBinary)
	require.False(t, runeLiteralCastIsTotal(bin, rune2), "binary charset")
	null := lit(types.T_varchar, "")
	null.GetLit().Isnull = true
	require.False(t, runeLiteralCastIsTotal(null, rune2))
	require.False(t, runeLiteralCastIsTotal(&plan.Expr{Typ: plan.Type{Id: int32(types.T_varchar)},
		Expr: &plan.Expr_Col{Col: &plan.ColRef{}}}, rune2), "a column")
}
