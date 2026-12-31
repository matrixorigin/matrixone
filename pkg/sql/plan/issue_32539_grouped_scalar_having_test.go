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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestBareScalarHavingScope(t *testing.T) {
	const base = "select g.k from grouped_rows g group by g.k having (select s.v from scalar_rows s where s.k = g.k)"
	for _, tc := range []struct {
		suffix string
		want   bool
	}{
		{"", true},
		{" window w as (partition by g.k)", false},
	} {
		stmts, err := parsers.Parse(context.Background(), dialect.MYSQL, base+tc.suffix, 1)
		require.NoError(t, err)
		require.Len(t, stmts, 1)
		stmt := stmts[0]
		defer stmt.Free()
		clause := stmt.(*tree.Select).Select.(*tree.SelectClause)
		require.Equal(t, tc.want, isBareScalarHavingWithSimpleGroup(clause))
	}
}

func TestGroupedScalarHavingNumericDomain(t *testing.T) {
	ctx := context.Background()
	unsigned := plan.Type{Id: int32(types.T_uint64), Width: 64}
	zero, err := groupedScalarHavingZero(ctx, unsigned)
	require.NoError(t, err)
	require.NotNil(t, zero)
	require.Equal(t, unsigned.Id, zero.Typ.Id)
	require.Equal(t, uint64(0), zero.GetLit().GetU64Val())

	unsignedWithEnum := unsigned
	unsignedWithEnum.Enumvalues = "one,two"
	unsignedWithCollation := unsigned
	unsignedWithCollation.EnumCollation = 1
	for _, typ := range []plan.Type{
		unsignedWithEnum,
		unsignedWithCollation,
		{Id: int32(types.T_enum)},
		{Id: int32(types.T_varchar)},
	} {
		zero, err = groupedScalarHavingZero(ctx, typ)
		require.NoError(t, err)
		require.Nil(t, zero)
	}
}

func TestGroupedScalarHavingDecimal256Zero(t *testing.T) {
	typ := plan.Type{
		Id:                int32(types.T_decimal256),
		Width:             39,
		Scale:             10,
		NumericAttributes: types.NumericAttributeUnsigned,
	}
	zero, err := groupedScalarHavingZero(context.Background(), typ)
	require.NoError(t, err)
	require.NotNil(t, zero)
	want := typ
	want.NotNullable = true
	require.Equal(t, want, zero.Typ)
	cast := zero.GetF()
	require.NotNil(t, cast)
	require.Equal(t, "cast", cast.GetFunc().GetObjName())
	require.Len(t, cast.Args, 2)
	literal := cast.Args[0].GetLit()
	require.NotNil(t, literal)
	require.False(t, literal.Isnull)
	require.Equal(t, "0", literal.GetSval())
	require.NotNil(t, cast.Args[1].GetT())
	require.Equal(t, want, cast.Args[1].Typ)
}
