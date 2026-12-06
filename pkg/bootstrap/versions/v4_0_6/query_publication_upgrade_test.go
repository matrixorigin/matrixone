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
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/bootstrap/versions"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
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
