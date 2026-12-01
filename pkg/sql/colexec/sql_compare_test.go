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

package colexec

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

func TestOrderFlags(t *testing.T) {
	const (
		asc   = plan.OrderBySpec_ASC
		desc  = plan.OrderBySpec_DESC
		first = plan.OrderBySpec_NULLS_FIRST
		last  = plan.OrderBySpec_NULLS_LAST
	)
	for _, c := range []struct {
		flag            plan.OrderBySpec_OrderByFlag
		desc, nullsLast bool
	}{
		{0, false, false},
		{asc, false, false},
		{asc | first, false, false},
		{asc | last, false, true},
		{desc, true, true},
		{desc | first, true, false},
		{desc | last, true, true},
		{desc | first | last, true, false},
	} {
		d, n := OrderFlags(c.flag)
		require.Equal(t, c.desc, d, c.flag)
		require.Equal(t, c.nullsLast, n, c.flag)
	}
}

func TestNewSQLCompares(t *testing.T) {
	spec := func(oid types.T, charset uint8, flag plan.OrderBySpec_OrderByFlag) *plan.OrderBySpec {
		return &plan.OrderBySpec{Flag: flag, Expr: &plan.Expr{Typ: plan.Type{Id: int32(oid), Charset: uint32(charset)}}}
	}
	mp := mpool.MustNewZero()
	a, b := vector.NewVec(types.T_int32.ToType(), mp), vector.NewVec(types.T_varchar.ToType(), mp)
	defer a.Free(mp)
	defer b.Free(mp)
	require.NoError(t, vector.AppendFixedList(a, []int32{1, 1, 2}, nil, mp))
	require.NoError(t, vector.AppendStringList(b, []string{"x", "X", "x"}, nil, mp))
	cols := vector.AppendSQLColumns(nil, a, b)

	specs := []*plan.OrderBySpec{
		spec(types.T_int32, 0, plan.OrderBySpec_DESC),
		spec(types.T_varchar, types.CharsetUTF8, 0),
	}
	order, err := NewSQLCompares(specs)
	require.NoError(t, err)
	require.Zero(t, order.Compare(cols, 0, cols, 1), "general_ci folds case")
	require.Positive(t, order.Compare(cols, 0, cols, 2), "DESC")
	identity, err := NewSQLIdentityCompares(specs)
	require.NoError(t, err)
	require.Positive(t, identity.Compare(cols, 0, cols, 1), "identity keeps the bytes")

	_, err = NewSQLCompares(append(specs, spec(types.T_tuple, 0, 0)))
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported))
}
