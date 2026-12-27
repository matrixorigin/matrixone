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

// TestOndupUpdateEnumSetColumns checks for each assignment whether its ENUM or SET
// column is read as a label. Only some forms of a whole assignment read labels. In
// all others each column keeps the stored number.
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
		{Name: "v4", Typ: plan.Type{Id: int32(types.T_rune4), Width: 4, Scale: types.RuneKindVarchar}},
		{Name: "u", Typ: unicodeEnum}, {Name: "x", Typ: plan.Type{Id: int32(types.T_text)}},
		{Name: "b", Typ: plan.Type{Id: int32(types.T_varbinary), Width: 20}}, {Name: "f", Typ: plan.Type{Id: int32(types.T_float64)}},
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
		{"v = (values(s))", 1},
		{"c = e", 1},
		{"b = e", 1},
		{"v = u", 1},
		{"v = (values(u))", 1},
		{"v4 = values(e)", 1},
		{"v = cast(e as char)", 1},
		{"v = convert(e, char)", 1},
		{"v = cast(u as char)", 1},
		{"n = length(u)", 1},
		{"v = cast(e as varchar)", 1},
		{"v = CAST(e AS VARCHAR)", 1},
		{"v = cast(values(s) as char)", 1},
		{"n = length(e)", 1},
		{"n = length(values(s))", 1},
		// other targets
		{"n = e", 0},
		{"n = concat(e)", 0},
		{"n = cast(e as char)", 0},
		{"n = if(e = 'green', 1, 2)", 0},
		{"f = length(e)", 0},
		{"e = length(e)", 0},
		{"s = length(s)", 0},
		{"v = length(e)", 0},
		{"e = e", 0},
		{"e = values(e)", 0},
		{"e = e2", 0},
		{"e = concat(e)", 0},
		{"e = cast(e as char)", 0},
		// another length or character set, or not a label alone
		{"v = cast(e as char(5))", 0},
		{"v = cast(e as varchar(5))", 0},
		{"v = cast(e as char character set utf8mb4)", 0},
		{"v = cast(e as binary)", 0},
		{"v = cast(concat(e) as char)", 0},
		{"v = cast(v as char)", 0},
		{"n = length(v)", 0},
		{"n = length(concat(e))", 0},
		{"n = length(e) + 1", 0},
		{"n = char_length(e)", 0},
		// other expressions
		{"v = concat(e)", 0},
		{"v = concat(e, '-', values(e), v, values(x), s)", 0},
		{"v = if(e = 'green', 'yes', 'no')", 0},
		{"v = if(e = 'green', e, 'x')", 0},
		{"v = if(e = 'green', s, cast('none' as char))", 0},
		{"v = if(s = 'a,b', s, v)", 0},
		{"v = if(n = 1, e, 'x')", 0},
		{"v = if(e = 2, 'x', 'y')", 0},
		{"e = if(e = 'green', e, values(e))", 0},
		{"s = if(s = 'a', values(s), s)", 0},
		{"v = ifnull(e, 'x')", 0},
		{"v = coalesce(e, v)", 0},
		{"v = case when e = 'green' then 'x' else 'y' end", 0},
		{"v = concat_ws('-', e, s)", 0},
		{"v = upper(e)", 0},
		{"v = e + 0", 0},
		{"v = nullif(e, 'red')", 0},
		{"v = (select concat(t.e))", 0},
		{"v = iff(e = 'green', 'x', 'y')", 0},
		{"n = -values(e)", 0},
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
			labels := strings.Count(text, moEnumCastIndexToValueFun) + strings.Count(text, moSetCastIndexToValueFun)
			require.Equal(t, test.labels, labels, text)
		})
	}
}
