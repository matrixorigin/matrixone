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

package compile

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/dependent"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// When a dependent cursor cannot open its input, for example because the
// statement's memory budget refuses the charge, the statement fails with that
// error. It used to panic: the failed pull returned a nil *pullTask, which as
// a continuation child is not nil, and the driver closed it (#35721).
func TestDependentPullFailureReturnsError(t *testing.T) {
	for _, tc := range []struct {
		name string
		sql  string
		rows int
	}{
		{"union all", dependentUnionAllSQL, 3},
		{"union distinct", `SELECT (WITH RECURSIVE x(k) AS (SELECT (SELECT n1.N_NATIONKEY) UNION SELECT k FROM x) SELECT COUNT(*) FROM x) FROM NATION n1`, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			failures, successes := 0, 0
			// Every cap from the smallest to one that fits the whole query. A
			// cap refuses only a charge that raises the statement's peak, so
			// this reaches the invocation's root pull and a node's input pull;
			// TestPullStepWithoutTask covers the helper all pulls share.
			for capBytes := uint64(64); capBytes <= 128<<10; capBytes += 64 {
				rows, err := runDependentWithBudget(t, tc.sql, capBytes)
				if err != nil {
					failures++
					var resource *process.ExecutionResourceError
					require.ErrorAs(t, err, &resource, "cap %d", capBytes)
					continue
				}
				successes++
				require.Equal(t, tc.rows, rows, "cap %d", capBytes)
			}
			require.NotZero(t, failures)
			require.NotZero(t, successes)
		})
	}
}

// runDependentWithBudget runs sql, which must be correlated, in one dependent
// operator under a statement budget of capBytes. It returns the rows or the
// statement's error; a panic fails the test.
func runDependentWithBudget(t *testing.T, sql string, capBytes uint64) (rows int, err error) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	budget := process.MustNewExecutionResourceBudget(capBytes, capBytes)
	defer budget.Close()
	generation, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	defer generation.Close()
	require.NoError(t, proc.SetExecutionResourceBudgetForTesting(generation))

	stmts, err := mysql.Parse(proc.Ctx, sql, 1)
	require.NoError(t, err)
	defer stmts[0].Free()
	mock := plan2.NewMockOptimizer(true, proc)
	query, err := plan2.NewBaseOptimizer(mock.CurrentContext()).Optimize(stmts[0], false, nil)
	require.NoError(t, err)
	registry, err := mpool.NewAllocationAccountRegistry(1, 8192)
	require.NoError(t, err)
	account, err := registry.OpenWithController(1<<28, generation)
	require.NoError(t, err)
	defer func() {
		account.Seal()
		_, ferr := registry.Finalize(account)
		require.NoError(t, ferr)
	}()
	c := &Compile{proc: proc, stmt: stmts[0]}
	template, err := dependent.Compile(proc.Ctx, query, nationFixtureSources, c.compileDependentKernel)
	require.NoError(t, err)
	op := &dependent.Operator{Template: template}
	defer op.Release()
	op.SetIsLast(true)
	require.NoError(t, op.SetAllocationAccount(account))
	defer func() {
		op.Free(proc, err != nil, err)
		require.NoError(t, op.ClearAllocationAccount(account))
	}()

	require.NotPanics(t, func() {
		if err = op.Prepare(proc); err != nil {
			return
		}
		for {
			var result vm.CallResult
			result, err = vm.Exec(op, proc)
			if err != nil || result.Batch == nil {
				return
			}
			rows += result.Batch.RowCount()
		}
	}, fmt.Sprintf("cap %d", capBytes))
	return rows, err
}
