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

package function

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestCheckConstraintAssert(t *testing.T) {
	proc := testutil.NewProcess(t)
	mp := proc.Mp()

	resolve := func() FuncGetResult {
		fn, err := GetFunctionByName(
			proc.Ctx,
			"_check_constraint_assert",
			[]types.Type{types.T_bool.ToType(), types.T_varchar.ToType()},
		)
		require.NoError(t, err)
		return fn
	}

	t.Run("success", func(t *testing.T) {
		flag := newVectorByType(mp, types.T_bool.ToType(), []bool{true}, &nulls.Nulls{})
		message := newVectorByType(mp, types.T_varchar.ToType(), []string{"unused"}, &nulls.Nulls{})
		defer flag.Free(mp)
		defer message.Free(mp)

		fn := resolve()
		result, err := RunFunctionDirectly(
			proc,
			fn.GetEncodedOverloadID(),
			[]*vector.Vector{flag, message},
			1,
		)
		require.NoError(t, err)
		defer result.Free(mp)
		require.Equal(t, []bool{true}, vector.MustFixedColWithTypeCheck[bool](result))
	})

	t.Run("constraint violation", func(t *testing.T) {
		flag := newVectorByType(mp, types.T_bool.ToType(), []bool{false}, &nulls.Nulls{})
		message := newVectorByType(
			mp,
			types.T_varchar.ToType(),
			[]string{"Check constraint 't_chk_1' is violated"},
			&nulls.Nulls{},
		)
		defer flag.Free(mp)
		defer message.Free(mp)

		fn := resolve()
		result, err := RunFunctionDirectly(
			proc,
			fn.GetEncodedOverloadID(),
			[]*vector.Vector{flag, message},
			1,
		)
		if result != nil {
			result.Free(mp)
		}
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrConstraintViolation), err)
		require.Contains(t, err.Error(), "t_chk_1")
	})
}

func TestViewCheckOptionAssert(t *testing.T) {
	proc := testutil.NewProcess(t)
	mp := proc.Mp()

	resolve := func() FuncGetResult {
		fn, err := GetFunctionByName(
			proc.Ctx,
			"assert",
			[]types.Type{types.T_bool.ToType(), types.T_varchar.ToType(), types.T_varchar.ToType()},
		)
		require.NoError(t, err)
		return fn
	}

	t.Run("true passes", func(t *testing.T) {
		flag := newVectorByType(mp, types.T_bool.ToType(), []bool{true}, &nulls.Nulls{})
		payload := newVectorByType(mp, types.T_varchar.ToType(), []string{"db1\x00v1"}, &nulls.Nulls{})
		errType := newVectorByType(mp, types.T_varchar.ToType(), []string{"view_check_failed"}, &nulls.Nulls{})
		defer flag.Free(mp)
		defer payload.Free(mp)
		defer errType.Free(mp)

		fn := resolve()
		res, err := RunFunctionDirectly(proc, fn.GetEncodedOverloadID(), []*vector.Vector{flag, payload, errType}, 1)
		require.NoError(t, err)
		defer res.Free(mp)
		require.Equal(t, []bool{true}, vector.MustFixedColWithTypeCheck[bool](res))
	})

	for _, tc := range []struct {
		name   string
		isNull bool
	}{
		{name: "false fails 1369", isNull: false},
		{name: "null fails 1369", isNull: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			nsp := &nulls.Nulls{}
			if tc.isNull {
				nsp.Add(0)
			}
			flag := newVectorByType(mp, types.T_bool.ToType(), []bool{false}, nsp)
			payload := newVectorByType(mp, types.T_varchar.ToType(), []string{"db1\x00v1"}, &nulls.Nulls{})
			errType := newVectorByType(mp, types.T_varchar.ToType(), []string{"view_check_failed"}, &nulls.Nulls{})
			defer flag.Free(mp)
			defer payload.Free(mp)
			defer errType.Free(mp)

			fn := resolve()
			res, err := RunFunctionDirectly(proc, fn.GetEncodedOverloadID(), []*vector.Vector{flag, payload, errType}, 1)
			if res != nil {
				res.Free(mp)
			}
			require.Error(t, err)
			var me *moerr.Error
			require.ErrorAs(t, err, &me)
			require.Equal(t, moerr.ER_VIEW_CHECK_FAILED, me.MySQLCode())
			require.Equal(t, moerr.MySQLDefaultSqlState, me.SqlState())
			require.Equal(t, "CHECK OPTION failed 'db1.v1'", me.Error())
		})
	}

	for _, badPayload := range []string{"not_a_view", "\x00v1", "db1\x00", "db1\x00v1\x00extra", "\x00\x00"} {
		t.Run("malformed payload rejected "+badPayload, func(t *testing.T) {
			flag := newVectorByType(mp, types.T_bool.ToType(), []bool{false}, &nulls.Nulls{})
			payload := newVectorByType(mp, types.T_varchar.ToType(), []string{badPayload}, &nulls.Nulls{})
			errType := newVectorByType(mp, types.T_varchar.ToType(), []string{"view_check_failed"}, &nulls.Nulls{})
			defer flag.Free(mp)
			defer payload.Free(mp)
			defer errType.Free(mp)

			fn := resolve()
			res, err := RunFunctionDirectly(proc, fn.GetEncodedOverloadID(), []*vector.Vector{flag, payload, errType}, 1)
			if res != nil {
				res.Free(mp)
			}
			require.Error(t, err)
			var me *moerr.Error
			require.ErrorAs(t, err, &me)
			require.NotEqual(t, moerr.ER_VIEW_CHECK_FAILED, me.MySQLCode())
			require.Contains(t, me.Error(), "invalid view CHECK OPTION payload")
		})
	}

	const pubPrefix = "\x00mo_public_assert:"

	t.Run("public tagged bad_null maps to 1048", func(t *testing.T) {
		flag := newVectorByType(mp, types.T_bool.ToType(), []bool{false}, &nulls.Nulls{})
		payload := newVectorByType(mp, types.T_varchar.ToType(), []string{"col1"}, &nulls.Nulls{})
		errType := newVectorByType(mp, types.T_varchar.ToType(), []string{pubPrefix + "bad_null"}, &nulls.Nulls{})
		defer flag.Free(mp)
		defer payload.Free(mp)
		defer errType.Free(mp)

		fn := resolve()
		res, err := RunFunctionDirectly(proc, fn.GetEncodedOverloadID(), []*vector.Vector{flag, payload, errType}, 1)
		if res != nil {
			res.Free(mp)
		}
		require.Error(t, err)
		var me *moerr.Error
		require.ErrorAs(t, err, &me)
		require.Equal(t, moerr.ER_BAD_NULL_ERROR, me.MySQLCode())
	})

	t.Run("public tagged view_check_failed rejected even when true", func(t *testing.T) {
		for _, condVal := range []bool{true, false} {
			flag := newVectorByType(mp, types.T_bool.ToType(), []bool{condVal}, &nulls.Nulls{})
			payload := newVectorByType(mp, types.T_varchar.ToType(), []string{"db1\x00v1"}, &nulls.Nulls{})
			errType := newVectorByType(mp, types.T_varchar.ToType(), []string{pubPrefix + "view_check_failed"}, &nulls.Nulls{})
			fn := resolve()
			res, err := RunFunctionDirectly(proc, fn.GetEncodedOverloadID(), []*vector.Vector{flag, payload, errType}, 1)
			if res != nil {
				res.Free(mp)
			}
			flag.Free(mp)
			payload.Free(mp)
			errType.Free(mp)
			require.Error(t, err)
			var me *moerr.Error
			require.ErrorAs(t, err, &me)
			require.Equal(t, moerr.ErrNotSupported, me.ErrorCode())
			require.NotEqual(t, moerr.ER_VIEW_CHECK_FAILED, me.MySQLCode())
		}
	})

	t.Run("public tagged non-reserved strings stay unmutated", func(t *testing.T) {
		for _, raw := range []string{
			"bad_view_check_failednull",
			"view_check_view_check_failedfailed",
			pubPrefix + "view_check_failed",
			pubPrefix + "bad_null",
		} {
			flag := newVectorByType(mp, types.T_bool.ToType(), []bool{false}, &nulls.Nulls{})
			payload := newVectorByType(mp, types.T_varchar.ToType(), []string{"db1\x00v1"}, &nulls.Nulls{})
			errType := newVectorByType(mp, types.T_varchar.ToType(), []string{pubPrefix + raw}, &nulls.Nulls{})
			fn := resolve()
			res, err := RunFunctionDirectly(proc, fn.GetEncodedOverloadID(), []*vector.Vector{flag, payload, errType}, 1)
			if res != nil {
				res.Free(mp)
			}
			flag.Free(mp)
			payload.Free(mp)
			errType.Free(mp)
			require.Error(t, err)
			var me *moerr.Error
			require.ErrorAs(t, err, &me)
			require.Equal(t, moerr.ErrInternal, me.ErrorCode(), raw)
			require.NotEqual(t, moerr.ER_VIEW_CHECK_FAILED, me.MySQLCode(), raw)
			require.NotEqual(t, moerr.ER_BAD_NULL_ERROR, me.MySQLCode(), raw)
		}
	})

	t.Run("multi-row public tagged rejects reserved row", func(t *testing.T) {
		flag := newVectorByType(mp, types.T_bool.ToType(), []bool{true, true}, &nulls.Nulls{})
		payload := newVectorByType(mp, types.T_varchar.ToType(), []string{"ok", "ok"}, &nulls.Nulls{})
		errType := newVectorByType(mp, types.T_varchar.ToType(), []string{pubPrefix + "bad_null", pubPrefix + "view_check_failed"}, &nulls.Nulls{})
		defer flag.Free(mp)
		defer payload.Free(mp)
		defer errType.Free(mp)

		fn := resolve()
		res, err := RunFunctionDirectly(proc, fn.GetEncodedOverloadID(), []*vector.Vector{flag, payload, errType}, 2)
		if res != nil {
			res.Free(mp)
		}
		require.Error(t, err)
		var me *moerr.Error
		require.ErrorAs(t, err, &me)
		require.Equal(t, moerr.ErrNotSupported, me.ErrorCode())
	})

	t.Run("view_check_failed_ignore warns 1369 per failed row and returns false", func(t *testing.T) {
		budget := process.NewWarningDiagnosticBudget(4096)
		warnings := process.NewWarningDiagnosticBatch(10, true, budget)
		proc.SetWarningDiagnosticBatch(warnings)
		defer proc.SetWarningDiagnosticBatch(nil)

		nsp := &nulls.Nulls{}
		nsp.Add(2)
		flag := newVectorByType(mp, types.T_bool.ToType(), []bool{true, false, false, true}, nsp)
		payload := newVectorByType(mp, types.T_varchar.ToType(), []string{"db1\x00v1", "db1\x00v1", "db1\x00v1", "db1\x00v1"}, &nulls.Nulls{})
		errType := newVectorByType(mp, types.T_varchar.ToType(), []string{"view_check_failed_ignore", "view_check_failed_ignore", "view_check_failed_ignore", "view_check_failed_ignore"}, &nulls.Nulls{})
		defer flag.Free(mp)
		defer payload.Free(mp)
		defer errType.Free(mp)

		fn := resolve()
		ov, err := GetFunctionById(proc.Ctx, fn.GetEncodedOverloadID())
		require.NoError(t, err)
		require.True(t, ov.HasRowScopedDiagnostics())

		res, err := RunFunctionDirectly(proc, fn.GetEncodedOverloadID(), []*vector.Vector{flag, payload, errType}, 4)
		require.NoError(t, err)
		defer res.Free(mp)
		require.Equal(t, []bool{true, false, false, true}, vector.MustFixedColWithTypeCheck[bool](res))

		total, records, owner, charge, _ := warnings.Take()
		if owner != nil {
			defer owner.Release(charge)
		}
		require.EqualValues(t, 2, total)
		require.Len(t, records, 2)
		for _, rec := range records {
			require.Equal(t, "Warning", rec.Level)
			require.Equal(t, moerr.ER_VIEW_CHECK_FAILED, rec.Code)
			require.Equal(t, "CHECK OPTION failed 'db1.v1'", rec.Message)
		}
	})

	t.Run("view_check_failed_ignore respects selectList and rejects public spoof or malformed payload", func(t *testing.T) {
		fn := resolve()
		ov, err := GetFunctionById(proc.Ctx, fn.GetEncodedOverloadID())
		require.NoError(t, err)
		execFn, _, _, _ := ov.GetExecuteMethod()

		budget := process.NewWarningDiagnosticBudget(4096)
		warnings := process.NewWarningDiagnosticBatch(10, true, budget)
		proc.SetWarningDiagnosticBatch(warnings)
		defer proc.SetWarningDiagnosticBatch(nil)

		flag := newVectorByType(mp, types.T_bool.ToType(), []bool{false, false}, &nulls.Nulls{})
		payload := newVectorByType(mp, types.T_varchar.ToType(), []string{"db1\x00v1", "db1\x00v1"}, &nulls.Nulls{})
		errType := newVectorByType(mp, types.T_varchar.ToType(), []string{"view_check_failed_ignore", "view_check_failed_ignore"}, &nulls.Nulls{})
		defer flag.Free(mp)
		defer payload.Free(mp)
		defer errType.Free(mp)

		result := vector.NewFunctionResultWrapper(types.T_bool.ToType(), mp)
		defer result.Free()
		require.NoError(t, result.PreExtendAndReset(2))
		sel := &FunctionSelectList{AnyNull: true, SelectList: []bool{false, true}}
		require.NoError(t, execFn([]*vector.Vector{flag, payload, errType}, result, proc, 2, sel))
		rv := result.GetResultVector()
		require.True(t, rv.GetNulls().Contains(0))
		require.False(t, rv.GetNulls().Contains(1))
		require.False(t, vector.MustFixedColWithTypeCheck[bool](rv)[1])

		total, _, owner, charge, _ := warnings.Take()
		if owner != nil {
			owner.Release(charge)
		}
		require.EqualValues(t, 1, total)

		// Public tagged view_check_failed_ignore rejected even when true.
		pubFlag := newVectorByType(mp, types.T_bool.ToType(), []bool{true}, &nulls.Nulls{})
		pubPayload := newVectorByType(mp, types.T_varchar.ToType(), []string{"db1\x00v1"}, &nulls.Nulls{})
		pubErrType := newVectorByType(mp, types.T_varchar.ToType(), []string{pubPrefix + "view_check_failed_ignore"}, &nulls.Nulls{})
		defer pubFlag.Free(mp)
		defer pubPayload.Free(mp)
		defer pubErrType.Free(mp)
		res, err := RunFunctionDirectly(proc, fn.GetEncodedOverloadID(), []*vector.Vector{pubFlag, pubPayload, pubErrType}, 1)
		if res != nil {
			res.Free(mp)
		}
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported))
	})
}
