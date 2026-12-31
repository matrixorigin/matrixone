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

func TestCheckConstraintAssertIgnoreWarnings(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.SetStmtProfile(&process.StmtProfile{})
	proc.GetStmtProfile().SetStatementRuntimeProfile("Insert", "DML", true)
	budget := process.NewWarningDiagnosticBudget(process.WarningDiagnosticMaxBytes)
	warnings := process.NewWarningDiagnosticBatch(64, false, budget)
	proc.SetWarningDiagnosticBatch(warnings)
	defer warnings.Discard()
	flags, err := vector.NewConstFixed(types.T_bool.ToType(), false, 3, proc.Mp())
	require.NoError(t, err)
	defer flags.Free(proc.Mp())
	message, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte("Check constraint 'ck_never' is violated"), 3, proc.Mp())
	require.NoError(t, err)
	defer message.Free(proc.Mp())
	fn, err := GetFunctionByName(proc.Ctx, "_check_constraint_assert", []types.Type{types.T_bool.ToType(), types.T_varchar.ToType(), types.T_bool.ToType()})
	require.NoError(t, err)
	mode, err := vector.NewConstFixed(types.T_bool.ToType(), true, 3, proc.Mp())
	require.NoError(t, err)
	defer mode.Free(proc.Mp())
	out, err := RunFunctionDirectly(proc, fn.GetEncodedOverloadID(), []*vector.Vector{flags, message, mode}, 3)
	if out != nil {
		defer out.Free(proc.Mp())
	}
	require.NoError(t, err)
	require.Equal(t, []bool{false, false, false}, vector.MustFixedColWithTypeCheck[bool](out))
	total, records, owner, charge, _ := warnings.Take()
	defer owner.Release(charge)
	require.EqualValues(t, 3, total)
	require.Len(t, records, 3)
	for _, record := range records {
		require.EqualValues(t, 3819, record.Code)
		require.Equal(t, "Warning", record.Level)
		require.Contains(t, record.Message, "ck_never")
	}
}

func TestCheckConstraintAssertStrictUnderIgnore(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.SetStmtProfile(&process.StmtProfile{})
	proc.GetStmtProfile().SetStatementRuntimeProfile("Delete", "DML", true)
	flags, err := vector.NewConstFixed(types.T_bool.ToType(), false, 1, proc.Mp())
	require.NoError(t, err)
	defer flags.Free(proc.Mp())
	message, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte("ck_child"), 1, proc.Mp())
	require.NoError(t, err)
	defer message.Free(proc.Mp())
	fn, err := GetFunctionByName(proc.Ctx, "_check_constraint_assert", []types.Type{types.T_bool.ToType(), types.T_varchar.ToType()})
	require.NoError(t, err)
	out, err := RunFunctionDirectly(proc, fn.GetEncodedOverloadID(), []*vector.Vector{flags, message}, 1)
	if out != nil {
		defer out.Free(proc.Mp())
	}
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrConstraintViolation), err)
}
