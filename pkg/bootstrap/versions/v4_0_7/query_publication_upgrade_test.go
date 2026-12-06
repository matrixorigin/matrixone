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

package v4_0_7

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/bootstrap/versions"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/require"
)

func TestQueryPublicationClusterUpgradeColumns(t *testing.T) {
	const ddlPrefix = "alter table mo_catalog.mo_pubs add column "
	columns := []struct {
		name, ddl, dataType, nullable, defaultValue string
	}{
		{"scope_kind", ddlPrefix + "scope_kind tinyint unsigned not null default 0", "TINYINT UNSIGNED", "NO", "0"},
		{"query_definition", ddlPrefix + "query_definition text default null", "TEXT", "YES", "NULL"},
	}
	start := slices.IndexFunc(clusterUpgEntries, func(entry versions.UpgradeEntry) bool {
		return strings.HasPrefix(entry.UpgSql, ddlPrefix+"scope_kind ")
	})
	require.GreaterOrEqual(t, start, 0)
	require.LessOrEqual(t, start+len(columns), len(clusterUpgEntries))
	entries := clusterUpgEntries[start : start+len(columns)]
	for i, entry := range entries {
		require.Equal(t, catalog.MO_CATALOG, entry.Schema)
		require.Equal(t, catalog.MO_PUBS, entry.TableName)
		require.Equal(t, versions.ADD_COLUMN, entry.UpgType)
		require.Equal(t, columns[i].ddl, entry.UpgSql)
	}

	pool := mpool.MustNewZeroNoFixed()
	t.Cleanup(func() {
		require.Zero(t, pool.CurrNB())
		mpool.DeleteMPool(pool)
	})
	checkColumn := func(t *testing.T, sql, name string) {
		t.Helper()
		require.Contains(t, sql, "FROM mo_catalog.mo_columns")
		require.Contains(t, sql, "AND account_id = 0")
		require.True(t, strings.HasSuffix(sql, "att_database = 'mo_catalog' and att_relname = 'mo_pubs' and attname = '"+name+"';"), sql)
	}
	t.Run("install both columns in order and then retry", func(t *testing.T) {
		var calls []string
		present := make(map[string]bool)
		txn := newVersionTxnExecutor(t, func(sql string) (executor.Result, error) {
			for _, column := range columns {
				if sql == column.ddl {
					require.False(t, present[column.name])
					calls = append(calls, "add "+column.name)
					present[column.name] = true
					return executor.Result{}, nil
				}
				if strings.HasSuffix(sql, "attname = '"+column.name+"';") {
					checkColumn(t, sql, column.name)
					calls = append(calls, "check "+column.name)
					if present[column.name] {
						return queryPublicationUpgradeColumnResult(t, pool, column.dataType, column.nullable, column.defaultValue), nil
					}
					return executor.Result{}, nil
				}
			}
			t.Fatalf("unexpected SQL: %s", sql)
			return executor.Result{}, nil
		})
		for _, entry := range entries {
			require.NoError(t, entry.Upgrade(txn, catalog.System_Account))
		}
		require.Equal(t, []string{"check scope_kind", "add scope_kind", "check query_definition", "add query_definition"}, calls)
		calls = nil
		for _, entry := range entries {
			require.NoError(t, entry.Upgrade(txn, catalog.System_Account))
		}
		require.Equal(t, []string{"check scope_kind", "check query_definition"}, calls)
	})
	injected := errors.New("injected mo_pubs catalog read error")
	for i, column := range columns {
		t.Run(column.name, func(t *testing.T) {
			for _, test := range []struct {
				name, dataType, nullable, defaultValue string
				readErr                                error
			}{
				{name: "wrong type", dataType: "VARCHAR", nullable: column.nullable, defaultValue: column.defaultValue},
				{name: "wrong default", dataType: column.dataType, nullable: column.nullable, defaultValue: "1"},
				{name: "wrong nullability", dataType: column.dataType, nullable: map[string]string{"YES": "NO", "NO": "YES"}[column.nullable], defaultValue: column.defaultValue},
				{name: "catalog read error", readErr: injected},
			} {
				t.Run(test.name, func(t *testing.T) {
					txn := newVersionTxnExecutor(t, func(sql string) (executor.Result, error) {
						checkColumn(t, sql, column.name)
						if test.readErr != nil {
							return executor.Result{}, test.readErr
						}
						return queryPublicationUpgradeColumnResult(t, pool, test.dataType, test.nullable, test.defaultValue), nil
					})
					err := entries[i].Upgrade(txn, catalog.System_Account)
					if test.readErr != nil {
						require.ErrorIs(t, err, test.readErr)
						return
					}
					require.ErrorAs(t, err, new(*IndexConflict))
					require.ErrorContains(t, err, "incompatible mo_pubs column "+column.name)
				})
			}
		})
	}
}

func queryPublicationUpgradeColumnResult(t *testing.T, pool *mpool.MPool, dataType, nullable, defaultValue string) executor.Result {
	t.Helper()
	text := types.T_varchar.ToType()
	number := types.T_int64.ToType()
	result := executor.NewMemResult([]types.Type{
		text, text, number, number, number, number, types.T_int32.ToType(), text, text, text,
	}, pool)
	result.NewBatchWithRowCount(1)
	require.NoError(t, executor.AppendStringRows(result, 0, []string{dataType}))
	require.NoError(t, executor.AppendStringRows(result, 1, []string{nullable}))
	for i := 2; i <= 5; i++ {
		require.NoError(t, executor.AppendFixedRows(result, i, []int64{0}))
	}
	require.NoError(t, executor.AppendFixedRows(result, 6, []int32{1}))
	require.NoError(t, executor.AppendStringRows(result, 7, []string{defaultValue}))
	require.NoError(t, executor.AppendStringRows(result, 8, []string{""}))
	require.NoError(t, executor.AppendStringRows(result, 9, []string{""}))
	return result.GetResult()
}
