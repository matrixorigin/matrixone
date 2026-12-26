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

package frontend

import (
	"fmt"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
)

func routineIntoFixed[T any](t *testing.T, mp *mpool.MPool, typ types.Type, value T) *vector.Vector {
	t.Helper()
	v, err := vector.NewConstFixed(typ, value, 1, mp)
	require.NoError(t, err)
	return v
}

func TestMySQLRoutineR2IntoValues(t *testing.T) {
	ctx := t.Context()
	ses := newTestSession(t, gomock.NewController(t))
	defer ses.Close()
	proc := testutil.NewProcess(t)
	mp := proc.Mp()
	ses.GetTxnCompileCtx().execCtx = &ExecCtx{reqCtx: ctx, proc: proc, ses: ses}
	back := &routineBatchExec{backExec: &backExec{backSes: &backSession{}}}
	body, err := parsers.ParseOne(ctx, dialect.MYSQL, "begin select c1,c2 into a,b from t; end", 1)
	require.NoError(t, err)
	defer body.Free()
	stmt := body.(*tree.CompoundStmt).Stmts[0]
	// Feed typed vectors through the real output callback. Free the input
	// before checking the stored values, including non-inline JSON data.
	run := func(t *testing.T, a, b *vector.Vector, target plan.Type) (map[string]any, error) {
		t.Helper()
		row := batch.NewWithSize(2)
		defer row.Clean(mp)
		row.Vecs[0], row.Vecs[1] = a, b
		row.SetRowCount(1)
		back.batches = []*batch.Batch{row}
		scope := map[string]any{"a": "old a", "b": "old b"}
		in := &Interpreter{
			ctx: ctx, ses: ses, bh: back,
			varScope:     &[]map[string]any{scope},
			varTypeScope: &[]map[string]plan.Type{{"a": plan2.MakePlan2Type(a.GetType()), "b": target}},
			fmtctx:       tree.NewFmtCtx(dialect.MYSQL, tree.WithQuoteString(true)),
		}
		_, err := in.interpret(stmt)
		require.Nil(t, back.backSes.procedureInto)
		return scope, err
	}
	check := func(t *testing.T, a, b *vector.Vector, wantA, wantB any) {
		t.Helper()
		got, err := run(t, a, b, plan2.MakePlan2Type(b.GetType()))
		require.NoError(t, err)
		require.Equal(t, map[string]any{"a": wantA, "b": wantB}, got)
	}
	for _, scale := range []int32{0, 3, 6} {
		t.Run(fmt.Sprintf("fsp%d", scale), func(t *testing.T) {
			dt, err := types.ParseDatetime("2026-01-02 03:04:05.123456", scale)
			require.NoError(t, err)
			tm, err := types.ParseTime("-01:02:03.654321", scale)
			require.NoError(t, err)
			check(t, routineIntoFixed(t, mp, types.New(types.T_datetime, 0, scale), dt),
				routineIntoFixed(t, mp, types.New(types.T_time, 0, scale), tm), dt.String2(scale), tm.String2(scale))
		})
	}
	for _, width := range []int32{16, 17, 38, 39, 65} {
		t.Run(fmt.Sprintf("decimal%d", width), func(t *testing.T) {
			var v *vector.Vector
			switch {
			case width <= 16:
				n, err := types.ParseDecimal64("1.25", width, 2)
				require.NoError(t, err)
				v = routineIntoFixed(t, mp, types.New(types.T_decimal64, width, 2), n)
			case width <= 38:
				n, err := types.ParseDecimal128("1.25", width, 2)
				require.NoError(t, err)
				v = routineIntoFixed(t, mp, types.New(types.T_decimal128, width, 2), n)
			default:
				n, err := types.ParseDecimal256("1.25", width, 2)
				require.NoError(t, err)
				v = routineIntoFixed(t, mp, types.New(types.T_decimal256, width, 2), n)
			}
			check(t, v, vector.NewConstNull(*v.GetType(), 1, mp), "1.25", nil)
		})
	}
	t.Run("json", func(t *testing.T) {
		j, err := types.ParseStringToByteJson("{\"a\": \"a string exceeding inline capacity\"}")
		require.NoError(t, err)
		data, err := types.EncodeJson(j)
		require.NoError(t, err)
		v, err := vector.NewConstBytes(types.T_json.ToType(), data, 1, mp)
		require.NoError(t, err)
		check(t, v, vector.NewConstNull(*v.GetType(), 1, mp), j.String(), nil)
	})
	t.Run("uuid_year", func(t *testing.T) {
		id, err := types.ParseUuid("45102fa8-f645-11ee-8c55-0242ac120002")
		require.NoError(t, err)
		check(t, routineIntoFixed(t, mp, types.T_uuid.ToType(), id),
			routineIntoFixed(t, mp, types.New(types.T_year, 4, 0), types.MoYear(2026)), id.String(), "2026")
	})
	t.Run("enum", func(t *testing.T) {
		v, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte("blue"), 1, mp)
		require.NoError(t, err)
		got, err := run(t, routineIntoFixed(t, mp, types.T_enum.ToType(), types.Enum(2)), v,
			plan.Type{Id: int32(types.T_enum), Enumvalues: "red,blue"})
		require.NoError(t, err)
		require.Equal(t, types.Enum(2), got["a"])
		require.Equal(t, "blue", got["b"])
	})
	t.Run("conversion_failure", func(t *testing.T) {
		v, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte("too wide"), 1, mp)
		require.NoError(t, err)
		got, err := run(t, routineIntoFixed(t, mp, types.T_int64.ToType(), int64(3)), v, plan.Type{Id: int32(types.T_varchar), Width: 2})
		require.Error(t, err)
		require.Equal(t, map[string]any{"a": "old a", "b": "old b"}, got)
	})
	t.Run("unsupported_source", func(t *testing.T) {
		got, err := run(t, routineIntoFixed(t, mp, types.T_int64.ToType(), int64(3)), routineIntoFixed(t, mp, types.T_Rowid.ToType(), types.Rowid{}), plan.Type{Id: int32(types.T_int64)})
		require.Error(t, err)
		require.Equal(t, map[string]any{"a": "old a", "b": "old b"}, got)
	})
	t.Run("empty_projection_mismatch", func(t *testing.T) {
		backSes := &backSession{procedureInto: &procedureInto{ctx: ctx, columns: 1}}
		exec := &ExecCtx{reqCtx: ctx, ses: ses, cw: exportStatusColumns{columns: []interface{}{&MysqlColumn{}, &MysqlColumn{}}}}
		err := executeResultRowStmtInBack(backSes, exec)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrSelectIntoColumns), "%v", err)
	})
}
