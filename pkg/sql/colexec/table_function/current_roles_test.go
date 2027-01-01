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

package table_function

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestCurrentRoleGrantQueryBoundsDistinctResults(t *testing.T) {
	require.Equal(t, "SELECT DISTINCT cast(granted_id AS bigint) FROM mo_catalog.mo_role_grant WHERE grantee_id IN (1,2) LIMIT 4097", buildCurrentRoleGrantQuery([]int64{1, 2}))
}

func roleRows(t *testing.T, proc *process.Process, cols ...[]int64) executor.Result {
	t.Helper()
	typs := make([]types.Type, len(cols))
	for i := range typs {
		typs[i] = types.T_int64.ToType()
	}
	result := executor.NewMemResult(typs, proc.Mp())
	result.NewBatchWithRowCount(len(cols[0]))
	for i, col := range cols {
		require.NoError(t, executor.AppendFixedRows(result, i, col))
	}
	return result.GetResult()
}

func TestCurrentRoleClosureMultipleRoots(t *testing.T) {
	proc := testutil.NewProcess(t)
	calls := 0
	run := func(_ *process.Process, sql string) (executor.Result, error) {
		calls++
		switch calls {
		case 1:
			require.Contains(t, sql, "IN (1,2)")
			return roleRows(t, proc, []int64{3, 4}), nil
		case 2:
			require.Contains(t, sql, "LIMIT 4097")
			// Diamond, cycle and unrelated grant. Only reachable IDs may escape.
			return roleRows(t, proc, []int64{3, 4, 5, 6, 9}, []int64{5, 5, 6, 1, 10}), nil
		default:
			t.Fatal("unexpected extra catalog read")
			return executor.Result{}, nil
		}
	}
	roles, err := currentRoleClosure(proc, []int64{1, 2, 1}, run)
	require.NoError(t, err)
	require.Equal(t, []int64{1, 2, 3, 4, 5, 6}, roles)
}

func TestCurrentRoleClosureTruncatedGraph(t *testing.T) {
	proc := testutil.NewProcess(t)
	calls := 0
	roles, err := currentRoleClosure(proc, []int64{1}, func(_ *process.Process, sql string) (executor.Result, error) {
		calls++
		switch calls {
		case 1:
			return roleRows(t, proc, []int64{2}), nil
		case 2:
			// A partial result must not be used to decide membership.
			ids := make([]int64, currentRoleClosureMaxRoles+1)
			for i := range ids {
				ids[i] = int64(i + 10)
			}
			return roleRows(t, proc, ids, ids), nil
		case 3:
			require.Contains(t, sql, "IN (2)")
			return roleRows(t, proc, []int64{3}), nil
		default:
			require.Contains(t, sql, "IN (3)")
			return executor.Result{}, nil
		}
	})
	require.NoError(t, err)
	require.Equal(t, []int64{1, 2, 3}, roles)
	require.Equal(t, 4, calls)
}

func TestCurrentRoleClosureLimitAndCancellation(t *testing.T) {
	proc := testutil.NewProcess(t)
	roots := make([]int64, currentRoleClosureMaxRoles+1)
	for i := range roots {
		roots[i] = int64(i)
	}
	empty := func(_ *process.Process, _ string) (executor.Result, error) { return executor.Result{}, nil }
	roles, err := currentRoleClosure(proc, roots[:currentRoleClosureMaxRoles], empty)
	require.NoError(t, err)
	require.Len(t, roles, currentRoleClosureMaxRoles)
	_, err = currentRoleClosure(proc, roots, empty)
	require.Error(t, err)
	_, err = currentRoleClosure(proc, roots[:currentRoleClosureMaxRoles], func(_ *process.Process, _ string) (executor.Result, error) {
		return roleRows(t, proc, []int64{currentRoleClosureMaxRoles}), nil
	})
	require.Error(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	proc.Ctx = ctx
	roles, err = currentRoleClosure(proc, []int64{1}, func(_ *process.Process, _ string) (executor.Result, error) {
		cancel()
		return executor.Result{}, nil
	})
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, roles)
}

func TestValidateCurrentRoleContext(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), 0)
	for _, mode := range []uint32{1, 2} {
		require.NoError(t, validateCurrentRoleContext(ctx, process.CurrentRoleContext{Mode: mode}))
	}
	require.Error(t, validateCurrentRoleContext(ctx, process.CurrentRoleContext{}))
	require.Error(t, validateCurrentRoleContext(ctx, process.CurrentRoleContext{Mode: 3}))
	require.Error(t, validateCurrentRoleContext(context.Background(), process.CurrentRoleContext{Mode: 1}))
	require.Error(t, validateCurrentRoleContext(ctx, process.CurrentRoleContext{Mode: 1, AccountID: 1}))
	require.Error(t, validateCurrentRoleContext(nil, process.CurrentRoleContext{Mode: 1}))
}

func TestCurrentRoleLiteralEscaping(t *testing.T) {
	require.Equal(t, `'a\\\\b''c'`, currentRoleLiteral(`a\\b'c`))
}

func TestCurrentRoleSQLRequiresTransaction(t *testing.T) {
	_, err := runCurrentRolesSQLAsAccount(nil, 0, "select 1")
	require.Error(t, err)
}
