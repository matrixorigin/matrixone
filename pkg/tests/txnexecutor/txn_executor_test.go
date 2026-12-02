// Copyright 2024 Matrix Origin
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

package txnexecutor

import (
	"context"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/require"
)

func TestTxnExecutor(t *testing.T) {
	cluster, err := embed.StartTestCluster(embed.WithCNCount(1), embed.WithDataPath(t.TempDir()))
	if cluster != nil {
		t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	}
	require.NoError(t, err)
	cn, err := cluster.GetCNService(0)
	require.NoError(t, err)
	exec := testutils.GetSQLExecutor(cn)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()

	t.Run("statement identity", func(t *testing.T) {
		err := exec.ExecTxn(ctx, func(txn executor.TxnExecutor) error {
			opt := executor.StatementOption{}.WithAccountID(1).WithUserID(2).WithRoleID(2)
			res, err := txn.Exec("select count(*) from mo_catalog.mo_tables", opt)
			if err == nil {
				res.Close()
			}
			return err
		}, executor.Options{}.WithWaitCommittedLogApplied())
		require.NoError(t, err)
	})

	t.Run("prepared parameters", func(t *testing.T) {
		const db = "prepared_params"
		testutils.CreateTestDatabase(t, db, cn)
		const selectRows = "select concat(id, '=', name) from t order by id"
		checkRows := func(res executor.Result, want ...string) {
			t.Helper()
			defer res.Close()
			var got []string
			res.ReadRows(func(_ int, columns []*vector.Vector) bool {
				got = append(got, executor.GetStringRows(columns[0])...)
				return true
			})
			require.Equal(t, want, got)
		}
		err := exec.ExecTxn(ctx, func(txn executor.TxnExecutor) error {
			txn.Use(db)
			res, err := txn.Exec("create table t (id int primary key, name varchar(20))", executor.StatementOption{})
			if err != nil {
				return err
			}
			res.Close()
			res, err = txn.Exec("insert into t values (?, ?), (?, ?)",
				executor.StatementOption{}.WithParams([]string{"1", "test", "3", "test3"}))
			if err != nil {
				return err
			}
			res.Close()
			res, err = txn.Exec(selectRows, executor.StatementOption{})
			if err != nil {
				return err
			}
			checkRows(res, "1=test", "3=test3")
			return nil
		}, executor.Options{})
		require.NoError(t, err)
		opts := executor.Options{}.WithDatabase(db)
		res, err := exec.Exec(ctx, "insert into t values (?, ?)", opts.WithForceRebuildPlan().WithStatementOption(
			executor.StatementOption{}.WithParams([]string{"2", "test2"})))
		require.NoError(t, err)
		res.Close()
		res, err = exec.Exec(ctx, selectRows, opts)
		require.NoError(t, err)
		checkRows(res, "1=test", "2=test2", "3=test3")
	})
}
