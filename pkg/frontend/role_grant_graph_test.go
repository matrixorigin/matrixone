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

package frontend

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

type roleGraphNoHookExec struct{ BackgroundExec }

type roleGraphNilProcessExec struct{ BackgroundExec }

func (bt *backgroundExecTest) execWithProcessHook(ctx context.Context, sql string, _ backExecProcessHook) error {
	return bt.Exec(ctx, sql)
}

func (roleGraphNilProcessExec) execWithProcessHook(
	ctx context.Context, _ string, hook backExecProcessHook,
) error {
	return hook(ctx, (*process.Process)(nil))
}

func TestLockRoleGrantGraphInBackgroundFailsClosed(t *testing.T) {
	ctx := context.Background()
	require.ErrorContains(t,
		lockRoleGrantGraphInBackground(ctx, roleGraphNoHookExec{}),
		"native background executor")
	require.ErrorContains(t,
		lockRoleGrantGraphInBackground(ctx, roleGraphNilProcessExec{}),
		"background process is unavailable")
}

type databaseRoleRows struct {
	*backgroundExecTest
	rows []interface{}
}

func (r *databaseRoleRows) GetExecResultSet() []interface{} { return r.rows }

func TestDatabaseRoleIndex(t *testing.T) {
	ctx := t.Context()
	priv := &privilege{objType: objectTypeDatabase, entries: []privilegeEntry{privilegeEntriesMap[PrivilegeTypeShowTables]}}
	result := func(data ...[]interface{}) ExecResult {
		return newMrsForRestoreStringRows([]string{"parent", "child"}, data)
	}
	bh := &databaseRoleRows{backgroundExecTest: newBackgroundExecTest(), rows: []interface{}{
		result([]interface{}{int64(3), int64(4)}, []interface{}{int64(4), int64(5)}),
		result([]interface{}{nil, int64(5)}, []interface{}{nil, int64(9)}),
	}}
	idx, err := loadDatabaseRoleIndex(ctx, bh, priv)
	require.NoError(t, err)
	grants, err := idx.grants(ctx, bh, 4)
	require.NoError(t, err)
	require.Equal(t, []int64{5}, grants)
	require.False(t, idx.candidates[4])
	require.True(t, idx.candidates[5])
	require.Len(t, bh.executedSQLs, 1)

	// A grant can be in a later result batch, beyond the prefetch budget.
	bh.rows = []interface{}{result(make([][]interface{}, databaseRoleIndexLimit)...), result([]interface{}{nil, int64(5)})}
	idx, err = loadDatabaseRoleIndex(ctx, bh, priv)
	require.NoError(t, err)
	require.Nil(t, idx)
	bh.rows = []interface{}{newMrsForInheritedRoleIdOfRoleId([][]interface{}{{int64(5), false}})}
	grants, err = idx.grants(ctx, bh, 4)
	require.NoError(t, err)
	require.Equal(t, []int64{5}, grants)
	require.Equal(t, getSqlForInheritedRoleIdOfRoleId(4), bh.currentSql)

	bh.sql2err[bh.executedSQLs[0]] = context.DeadlineExceeded
	idx, err = loadDatabaseRoleIndex(ctx, bh, priv)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Nil(t, idx)
}
