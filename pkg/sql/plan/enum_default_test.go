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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestEnumLiteralDefaults(t *testing.T) {
	for _, tc := range []struct {
		value string
		want  types.Enum
	}{
		{"1", 1}, {"2", 2}, {"'T'", 1}, {"'E'", 2},
		{"'1'", 0}, {"'2'", 0}, {"0", 0}, {"3", 0}, {"-1", 0},
	} {
		t.Run(tc.value, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			stmt, err := parsers.ParseOne(proc.Ctx, dialect.MYSQL,
				"create table t(e enum('T','E') default "+tc.value+")", 1)
			require.NoError(t, err)
			defer stmt.Free()
			col := stmt.(*tree.CreateTable).Defs[0].(*tree.ColumnTableDef)
			payload, encoding, err := types.EncodeEnumMembers([]string{"T", "E"})
			require.NoError(t, err)
			typ := planpb.Type{Id: int32(types.T_enum), Enumvalues: payload, Charset: encoding, EnumCollation: types.EnumCollationUTF8Bin}
			def, err := buildDefaultExpr(proc.Ctx, col, typ, proc)
			if tc.want == 0 {
				require.Error(t, err)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidDefault), "%v", err)
				return
			}
			require.NoError(t, err)
			result, free, err := colexec.GetReadonlyResultFromExpression(proc, def.Expr, []*batch.Batch{batch.EmptyForConstFoldBatch})
			require.NoError(t, err)
			defer free()
			require.False(t, result.IsNull(0))
			require.Equal(t, tc.want, vector.GetFixedAtWithTypeCheck[types.Enum](result, 0))
		})
	}

	for _, tc := range []struct {
		literal string
		want    types.Enum
	}{{"1.5", 1}, {"0.5", 0}} {
		t.Run("decimal "+tc.literal, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			stmt, err := parsers.ParseOne(proc.Ctx, dialect.MYSQL,
				"create table t(e enum('x','"+tc.literal+"') default "+tc.literal+")", 1)
			require.NoError(t, err)
			defer stmt.Free()
			col := stmt.(*tree.CreateTable).Defs[0].(*tree.ColumnTableDef)
			payload, encoding, err := types.EncodeEnumMembers([]string{"x", tc.literal})
			require.NoError(t, err)
			typ := planpb.Type{Id: int32(types.T_enum), Enumvalues: payload, Charset: encoding, EnumCollation: types.EnumCollationUTF8Bin}
			def, err := buildDefaultExpr(proc.Ctx, col, typ, proc)
			if tc.want == 0 {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidDefault), "%v", err)
				return
			}
			require.NoError(t, err)
			result, free, err := colexec.GetReadonlyResultFromExpression(proc, def.Expr, []*batch.Batch{batch.EmptyForConstFoldBatch})
			require.NoError(t, err)
			defer free()
			require.Equal(t, tc.want, vector.GetFixedAtWithTypeCheck[types.Enum](result, 0))
		})
	}
}
