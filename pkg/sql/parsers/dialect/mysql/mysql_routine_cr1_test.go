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

package mysql

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func TestMySQLRoutineCR1RoundTripFloatZeroScale(t *testing.T) {
	t.Run("function_param_local_return_and_cast", func(t *testing.T) {
		sql := "create function f(p float(8,0), q float(8), r float(8,1)) returns double(10,0) " +
			"begin declare x float(8,0) default 1.75; declare y double precision(10,0); " +
			"declare z real(10,0); declare u float(8,0) unsigned; " +
			"return cast(x as float(8,0)) + p + q + r + y + z + u; end"
		routineReplay(t, sql,
			"p float(8, 0), q float(8), r float(8, 1)",
			"returns double(10, 0)",
			"declare x float(8, 0) default 1.75;",
			"declare y double(10, 0) default null;",
			"declare z real(10, 0) default null;",
			"declare u float(8, 0) unsigned default null;",
			"cast(x as float(8, 0))",
		)

		stmt, err := ParseOne(context.Background(), sql, 1)
		require.NoError(t, err)
		defer stmt.Free()
		formatted := tree.String(stmt, dialect.MYSQL)
		replayed, err := ParseOne(context.Background(), formatted, 1)
		require.NoError(t, err)
		defer replayed.Free()

		cf := replayed.(*tree.CreateFunction)
		p0 := cf.Args[0].(*tree.FunctionArgDecl).Type.(*tree.T).InternalType
		p1 := cf.Args[1].(*tree.FunctionArgDecl).Type.(*tree.T).InternalType
		p2 := cf.Args[2].(*tree.FunctionArgDecl).Type.(*tree.T).InternalType
		ret := cf.ReturnType.Type.(*tree.T).InternalType
		require.Equal(t, int32(8), p0.DisplayWith)
		require.Equal(t, int32(0), p0.Scale)
		require.Equal(t, int32(8), p1.DisplayWith)
		require.Equal(t, int32(tree.NotDefineDec), p1.Scale)
		require.Equal(t, int32(8), p2.DisplayWith)
		require.Equal(t, int32(1), p2.Scale)
		require.Equal(t, int32(10), ret.DisplayWith)
		require.Equal(t, int32(0), ret.Scale)
	})

	t.Run("procedure_args_preserve_zero_scale", func(t *testing.T) {
		routineReplay(
			t,
			"create procedure p(in a float(8,0), inout b double(10,0), out c float(8), out d float(8,2)) begin select a; end",
			"in a float(8, 0), inout b double(10, 0), out c float(8), out d float(8, 2)",
		)
	})

	t.Run("standalone_default_format_unchanged", func(t *testing.T) {
		stmt, err := ParseOne(context.Background(), "select cast(1.75 as float(8,0))", 1)
		require.NoError(t, err)
		defer stmt.Free()
		require.Equal(t, "select cast(1.75 as float(8))", tree.String(stmt, dialect.MYSQL))
	})
}
