// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package v4_0_6

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/bootstrap/versions"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/require"
)

func TestEnsureQueryPublicationCatalog(t *testing.T) {
	for _, tc := range []struct {
		name        string
		initial     map[string]versions.ColumnInfo
		alterations int
		injected    bool
		wantErr     string
	}{
		{name: "published catalog", alterations: 2},
		{name: "fully migrated", initial: map[string]versions.ColumnInfo{
			"scope_kind":       {IsExits: true, ColType: "tinyint unsigned", Default: "0", Position: 14},
			"query_definition": {IsExits: true, ColType: "text", Nullable: true, Position: 15},
		}},
		{name: "only scope migrated", initial: map[string]versions.ColumnInfo{
			"scope_kind": {IsExits: true, ColType: "tinyint unsigned", Default: "0", Position: 14},
		}, alterations: 1},
		{name: "incompatible signed scope", initial: map[string]versions.ColumnInfo{
			"scope_kind": {IsExits: true, ColType: "tinyint", Default: "0", Position: 14},
		}, wantErr: "incompatible mo_pubs column scope_kind"},
		{name: "read failure", injected: true, wantErr: "catalog unavailable"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			defer func() { require.Zero(t, mp.CurrNB()) }()
			defs := map[string]versions.ColumnInfo{"comment": {IsExits: true, ColType: "text", Nullable: true, Position: 13}}
			for name, col := range tc.initial {
				defs[name] = col
			}
			alters := 0
			txn := executor.NewMemTxnExecutor(func(sql string) (executor.Result, error) {
				if strings.HasPrefix(sql, "alter table ") {
					alters++
					for _, c := range queryPublicationColumns {
						if strings.Contains(sql, "add column "+c.name+" ") {
							defs[c.name] = versions.ColumnInfo{IsExits: true, ColType: c.columnType, Nullable: c.nullable, Default: c.defaultValue, Position: c.position}
						}
					}
					return executor.Result{}, nil
				}
				if tc.injected {
					return executor.Result{}, errors.New("catalog unavailable")
				}
				for name, col := range defs {
					if strings.Contains(sql, "attname = '"+name+"'") {
						return queryPublicationUpgradeColumnResult(t, mp, col), nil
					}
				}
				return executor.Result{}, nil
			}, nil)
			err := EnsureQueryPublicationCatalog(txn)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
				require.NoError(t, EnsureQueryPublicationCatalog(txn))
			}
			require.Equal(t, tc.alterations, alters)
		})
	}
}

func queryPublicationUpgradeColumnResult(t *testing.T, mp *mpool.MPool, col versions.ColumnInfo) executor.Result {
	stringType, integer, big := types.T_varchar.ToType(), types.T_int32.ToType(), types.T_int64.ToType()
	result := executor.NewMemResult([]types.Type{stringType, stringType, big, big, big, big, integer, stringType, stringType, stringType}, mp)
	result.NewBatchWithRowCount(1)
	nullable := "NO"
	if col.Nullable {
		nullable = "YES"
	}
	for index, value := range map[int]string{0: col.ColType, 1: nullable, 7: col.Default, 8: "", 9: ""} {
		require.NoError(t, executor.AppendStringRows(result, index, []string{value}))
	}
	for i := 2; i <= 5; i++ {
		require.NoError(t, executor.AppendFixedRows(result, i, []int64{0}))
	}
	require.NoError(t, executor.AppendFixedRows(result, 6, []int32{col.Position}))
	return result.GetResult()
}

// A malformed final row in a full page must still advance the cursor. The
// next account can have the same publication name and the same logical IDs.
func TestEnsureQueryPublicationSources(t *testing.T) {
	pool := mpool.MustNewZero()
	defer func() { require.Zero(t, pool.CurrNB()) }()
	raw, err := pubsub.EncodeQueryPublication(&pubsub.QueryPublicationDefinition{
		Version: pubsub.QueryPublicationVersion, ID: "01234567-89ab-cdef-0123-456789abcdef", SQL: "select 1",
		Sources: []pubsub.QueryPublicationSource{
			{Name: "right_source", LogicalID: 44, PhysicalID: 99},
			{Name: "left_source", LogicalID: 13, PhysicalID: 55},
			{Name: "invalidated_source", LogicalID: pubsub.InvalidQueryPublicationTable, PhysicalID: 88},
		},
		Columns: []pubsub.QueryPublicationColumn{{Name: "result"}},
	})
	require.NoError(t, err)
	text := types.T_varchar.ToType()
	rows := func(account int32, count int) executor.Result {
		names := make([]string, count)
		definitions := make([]string, count)
		accounts := make([]int32, count)
		databases := make([]uint64, count)
		for i := range names {
			names[i] = fmt.Sprintf("pub%02d", i)
			definitions[i] = "{"
			accounts[i], databases[i] = account, 51
		}
		definitions[0] = string(raw)
		result := executor.NewMemResult([]types.Type{types.T_int32.ToType(), text, types.T_uint64.ToType(), text}, pool)
		result.NewBatchWithRowCount(count)
		require.NoError(t, executor.AppendFixedRows(result, 0, accounts))
		require.NoError(t, executor.AppendStringRows(result, 1, names))
		require.NoError(t, executor.AppendFixedRows(result, 2, databases))
		require.NoError(t, executor.AppendStringRows(result, 3, definitions))
		return result.GetResult()
	}

	var exists bool
	var pages, creates int
	var inserts []string
	txn := executor.NewMemTxnExecutor(func(sql string) (executor.Result, error) {
		switch {
		case strings.Contains(sql, "FROM mo_catalog.mo_tables"):
			require.Contains(t, sql, "reldatabase = 'mo_task' AND relname = 'mo_query_publication_sources'")
			if !exists {
				return executor.Result{}, nil
			}
			result := executor.NewMemResult([]types.Type{text, text, types.T_uint32.ToType(), text}, pool)
			result.NewBatchWithRowCount(1)
			require.NoError(t, executor.AppendStringRows(result, 3, []string{pubsub.QueryPublicationSourceCatalogComment}))
			return result.GetResult(), nil
		case sql == pubsub.QueryPublicationSourceCatalogDDL:
			creates++
			exists = true
			return executor.Result{}, nil
		case strings.HasPrefix(sql, "select account_id,pub_name,database_id,query_definition from mo_catalog.mo_pubs"):
			require.Contains(t, sql, "scope_kind=1")
			require.Contains(t, sql, "length(query_definition)<=131072")
			require.True(t, strings.HasSuffix(sql, "order by account_id,pub_name limit 32"))
			pages++
			if pages == 1 {
				require.NotContains(t, sql, "account_id>")
				return rows(7, 32), nil
			}
			require.Contains(t, sql, "account_id>7 or (account_id=7 and pub_name>'pub31')")
			return rows(8, 1), nil
		case strings.HasPrefix(sql, "insert into mo_task.mo_query_publication_sources"):
			inserts = append(inserts, sql)
		default:
			t.Fatalf("unexpected statement %q", sql)
		}
		return executor.Result{}, nil
	}, nil)

	require.NoError(t, EnsureQueryPublicationSources(txn))
	require.NoError(t, EnsureQueryPublicationSources(txn))
	require.Equal(t, 1, creates)
	require.Equal(t, 2, pages)
	require.Equal(t, []string{
		"insert into mo_task.mo_query_publication_sources (account_id,database_id,logical_id,pub_name) values (7,51,13,'pub00'),(7,51,44,'pub00')",
		"insert into mo_task.mo_query_publication_sources (account_id,database_id,logical_id,pub_name) values (8,51,13,'pub00'),(8,51,44,'pub00')",
	}, inserts)
}

func TestEnsureQueryPublicationSourcesPropagatesBackfillError(t *testing.T) {
	failed := errors.New("backfill failed")
	calls := 0
	txn := executor.NewMemTxnExecutor(func(sql string) (executor.Result, error) {
		calls++
		if strings.HasPrefix(sql, "select account_id,pub_name,") {
			return executor.Result{}, failed
		}
		return executor.Result{}, nil
	}, nil)
	require.ErrorIs(t, EnsureQueryPublicationSources(txn), failed)
	require.Equal(t, 3, calls)
}

func TestEnsureQueryPublicationSourcesRejectsUnownedTable(t *testing.T) {
	pool := mpool.MustNewZero()
	defer func() { require.Zero(t, pool.CurrNB()) }()
	txn := executor.NewMemTxnExecutor(func(sql string) (executor.Result, error) {
		require.Contains(t, sql, "reldatabase = 'mo_task' AND relname = 'mo_query_publication_sources'")
		text := types.T_varchar.ToType()
		result := executor.NewMemResult([]types.Type{text, text, types.T_uint32.ToType(), text}, pool)
		result.NewBatchWithRowCount(1)
		require.NoError(t, executor.AppendStringRows(result, 3, []string{"an existing table"}))
		return result.GetResult(), nil
	}, nil)
	require.ErrorContains(t, EnsureQueryPublicationSources(txn), "unexpected object at mo_task.mo_query_publication_sources")
}
