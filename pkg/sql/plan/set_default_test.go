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
	"context"
	"strconv"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestSetLiteralDefault(t *testing.T) {
	domain64 := func(first string) string {
		members := []string{"'" + first + "'"}
		for i := 1; i < 64; i++ {
			members = append(members, "'member"+strconv.Itoa(i)+"'")
		}
		return "set(" + strings.Join(members, ",") + ")"
	}
	for _, tc := range []struct {
		name, declaration   string
		want                uint64
		invalid, expression bool
	}{
		{name: "member list", declaration: "set('a','b') default 'b,a'", want: 3},
		{name: "empty string", declaration: "set('a','b') default ''", want: 0},
		{name: "quoted numeric member", declaration: "set('x','1') default '1'", want: 2},
		{name: "numeric bitmap", declaration: "set('x','1') default 1", want: 1},
		{name: "zero bitmap", declaration: "set('x','0') default 0", want: 0},
		{name: "boolean bitmap", declaration: "set('x','1') default true", want: 1},
		{name: "decimal bitmap", declaration: "set('x','1.9') default 1.9", want: 1},
		{name: "float bitmap", declaration: "set('x','1') default 1e0", want: 1},
		{name: "hex string", declaration: "set('1','a') default 0x31", want: 1},
		{name: "empty member bitmap", declaration: "set('','1') default 1", want: 1},
		{name: "64 bit high bitmap", declaration: domain64("9223372036854775808") + " default 9223372036854775808", want: uint64(1) << 63},
		{name: "64 bit negative bitmap", declaration: domain64("-1") + " default -1", want: ^uint64(0)},
		{name: "64 bit decimal bitmap", declaration: domain64("9223372036854775808.0") + " default 9223372036854775808.0", want: uint64(1)<<63 - 1},
		{name: "64 bit unsigned maximum", declaration: domain64("18446744073709551615") + " default 18446744073709551615", want: ^uint64(0)},
		{name: "64 bit decimal minimum", declaration: domain64("-9223372036854775809.0") + " default -9223372036854775809.0", want: uint64(1) << 63},
		{name: "missing member", declaration: "set('a','b') default 'missing'", invalid: true},
		{name: "numeric string is not a member", declaration: "set('a','b') default '1'", invalid: true},
		{name: "numeric literal is not a member", declaration: "set('a','b') default 1", invalid: true},
		{name: "partial missing member", declaration: "set('a','b') default 'a,missing'", invalid: true},
		{name: "invalid bitmap", declaration: "set('x','-1') default -1", invalid: true},
		{name: "bit literal is not a member", declaration: "set('1','a') default b'1'", invalid: true},
		{name: "parenthesized expression", declaration: "set('a','b') default ('missing')", expression: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			defer proc.Free()
			stmt, err := mysql.ParseOne(context.Background(), "create table t (v "+tc.declaration+")", 1)
			require.NoError(t, err)
			defer stmt.Free()
			col := stmt.(*tree.CreateTable).Defs[0].(*tree.ColumnTableDef)
			typ, err := getTypeFromAst(context.Background(), col.Type)
			require.NoError(t, err)
			def, err := buildDefaultExpr(col, typ, proc)
			if tc.invalid {
				require.Error(t, err)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidDefault), "%v", err)
				return
			}
			require.NoError(t, err)
			if tc.expression {
				return
			}
			executor, err := colexec.NewExpressionExecutor(proc, def.Expr)
			require.NoError(t, err)
			defer executor.Free()
			value, err := executor.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
			require.NoError(t, err)
			require.Equal(t, tc.want, vector.GetFixedAtWithTypeCheck[uint64](value, 0))
		})
	}
}

func TestInheritedSetDomainMatchesDefinition(t *testing.T) {
	stmt, err := mysql.ParseOne(t.Context(), "create table t(s set('b','a') default 'missing')", 1)
	require.NoError(t, err)
	defer stmt.Free()
	create := stmt.(*tree.CreateTable)
	col := create.Defs[0].(*tree.ColumnTableDef)
	source := Type{Id: int32(types.T_uint64), Enumvalues: "b,a"}
	create.InheritedEnumSetTypes = map[string]Type{"s": source}
	got, err := getCreateColumnType(t.Context(), create, col, enumDDLDefault{})
	require.NoError(t, err)
	require.Equal(t, source, got)

	create.InheritedEnumSetTypes["s"] = Type{Id: int32(types.T_uint64), Enumvalues: "a,b"}
	_, err = getCreateColumnType(t.Context(), create, col, enumDDLDefault{})
	require.Error(t, err, "reconstruction must not silently change bitmap positions")
}
