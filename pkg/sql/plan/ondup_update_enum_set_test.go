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
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

// TestOndupUpdateEnumSetColumns checks for each assignment how many ENUM and
// SET columns are read as labels. All others keep the stored number.
func TestOndupUpdateEnumSetColumns(t *testing.T) {
	enum := plan.Type{Id: int32(types.T_enum), Enumvalues: "red,green"}
	otherEnum := plan.Type{Id: int32(types.T_enum), Enumvalues: "green,red"}
	unicodeEnum := plan.Type{Id: int32(types.T_enum), Enumvalues: "red,green", EnumCollation: uint32(types.CharsetUTF8MB4UnicodeCI)}
	set := plan.Type{Id: int32(types.T_uint64), Enumvalues: "a,b"}
	tableDef := &plan.TableDef{Name: "t", Name2ColIndex: map[string]int32{}}
	for i, col := range []*plan.ColDef{
		{Name: "e", Typ: enum}, {Name: "s", Typ: set}, {Name: "e2", Typ: otherEnum},
		{Name: "v", Typ: plan.Type{Id: int32(types.T_varchar), Width: 20}}, {Name: "n", Typ: plan.Type{Id: int32(types.T_int32)}},
		{Name: "c", Typ: plan.Type{Id: int32(types.T_rune4), Width: 4}},
		{Name: "u", Typ: unicodeEnum},
	} {
		tableDef.Cols = append(tableDef.Cols, col)
		tableDef.Name2ColIndex[col.Name] = int32(i)
	}
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true, newPlanTestProcess(t)), false, false)

	for _, test := range []struct {
		assignment string
		labels     int
	}{
		{"v = e", 1},
		{"v = values(s)", 1},
		{"v = (e)", 1},
		{"c = e", 1},
		{"v = ifnull(e, 'none')", 2},
		{"v = if(n = 1, e, c)", 1},
		{"v = coalesce(values(e), v, null, s)", 2},
		{"v = if(n > 3, e, concat(s, '!'))", 2},
		{"v = case when n = 1 then e when n = 2 then 'x' end", 1},
		{"v = case e when 1 then s else 'x' end", 1},
		{"v = concat(e, values(e), s)", 3},
		{"v = concat(ifnull(e, '-'), e + s)", 2},
		{"v = concat_ws('-', e, if(n > 3, s, v))", 2},
		{"v = left(e, s)", 1},
		{"v = trim(both 'g' from e)", 1},
		{"n = length(e)", 1},
		{"n = abs(length(e)) + s", 1},
		{"v = if(e = 'green', 'yes', 'no')", 1},
		{"v = if('green' <> values(e), 'yes', 'no')", 1},
		{"n = s in ('a', 'a,b')", 1},
		{"e = if(e = 'green', e, values(e))", 1},
		{"e = if(e in ('green', 'red') and s = 'a', e, values(e))", 2},
		{"v = concat(e, user(), now(), cast(n as char))", 1},
		{"v = u", 1},
		{"v = (values(u))", 1},
		{"v = if(n = 1, v, u)", 0},
		{"v = concat(u, '!')", 0},
		{"v = if(u = 'green', 'yes', 'no')", 0},
		{"v = if(n = 1, schema(), concat(u, '!'))", 0},
		{"v = concat(e, u)", 0},
		{"v = concat(e, v collate utf8mb4_unicode_ci)", 0},
		{"v = concat(e, cast(n as char character set utf8mb4))", 0},
		{"v = concat(e, _binary 'x')", 0},
		{"v = concat(e, x'41')", 0},
		{"v = concat(e, (select 'x'))", 0},
		{"v = concat(e, json_quote(v))", 0},
		{"n = e", 0},
		{"n = e + s", 0},
		{"n = -values(e)", 0},
		{"n = ifnull(e, 'x')", 0},
		{"v = e + 0", 0},
		{"v = ifnull(e, 0)", 0},
		{"v = ifnull(e, n)", 0},
		{"v = concat(ifnull(e, 0), if(true, s, 1))", 0},
		{"v = concat(coalesce(e, length(v)))", 0},
		{"v = nullif(e, 1)", 0},
		{"n = nullif(values(e), 'red')", 0},
		{"v = left('abc', nullif(e, 'red'))", 0},
		{"v = left('abc', if(n = 1, case e when 'red' then 1 when n then 3 end, 2))", 0},
		{"v = case e when 'red' then 'x' when n then 'y' end", 0},
		{"n = case '2' when e then 1 when values(s) then 2 end", 0},
		{"v = greatest(e, values(e))", 0},
		{"v = mod(e, s)", 0},
		{"v = date_add('2020-01-01', interval e day)", 0},
		{"v = e like 2", 0},
		{"v = e = 2", 0},
		{"v = e = n", 0},
		{"v = e <=> 2", 0},
		{"v = e in (1, 2)", 0},
		{"v = e between 1 and 2", 0},
		{"v = case ifnull(s, 0) when 3 then 'ok' when '4' then 'x' end", 0},
		{"v = (e, n) = (2, 2)", 0},
		{"v = (select concat(t.e, t.s))", 0},
		{"v = (select ifnull(t.s, 0) = q.e from (select 3 as e) q)", 0},
		{"e = e", 0},
		{"e = values(e)", 0},
		{"e = e2", 0},
		{"e = coalesce(values(e), e)", 0},
		{"e = concat(e, '')", 0},
		{"e = length(e)", 0},
		{"s = s | 1", 0},
	} {
		t.Run(test.assignment, func(t *testing.T) {
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL,
				"insert into t(e) values ('red') on duplicate key update "+test.assignment, 1)
			require.NoError(t, err)
			update := stmt.(*tree.Insert).OnDuplicateUpdate[0]
			target := tableDef.Cols[tableDef.Name2ColIndex[update.Names[0].ColName()]].Typ
			binder := NewOndupUpdateBinder(t.Context(), builder, NewBindContext(builder, nil), 11, 7, tableDef, "db", "t", 1)
			expr, err := binder.BindAssignmentExpr(update.Expr, target)
			require.NoError(t, err)
			text := expr.String()
			// e = 'green' is bound as e = the ENUM value green.
			labels := strings.Count(text, moEnumCastIndexToValueFun) + strings.Count(text, moSetCastIndexToValueFun) +
				strings.Count(text, "enumVal:")
			require.Equal(t, test.labels, labels, text)
		})
	}
}
