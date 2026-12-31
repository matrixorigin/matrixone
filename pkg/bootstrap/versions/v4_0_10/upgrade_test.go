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

package v4_0_10

import (
	"fmt"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/bootstrap/versions"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/sysview"
	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/require"
)

func TestCreateHiveCatalogPerTenantIsIdempotent(t *testing.T) {
	var account uint32
	// Tenant 42 is already on the previous information-schema view generation.
	// Tenant 0 is fresh; repeating both upgrades must be a no-op.
	created := map[uint32]map[string]string{
		42: {"COLUMNS": sysview.InformationSchemaColumnsPreCommentValueDDL, "TABLES": sysview.InformationSchemaTablesPreCommentValueDDL},
	}
	stub := gostub.Stub(&versions.CheckTableDefinition, func(_ executor.TxnExecutor, id uint32, schema, table string) (bool, error) {
		require.Equal(t, catalog.MO_CATALOG, schema)
		require.Equal(t, catalog.HiveCatalogs, table)
		account = id
		_, exists := created[id][table]
		return exists, nil
	})
	stub.Stub(&versions.CheckViewDefinition, func(_ executor.TxnExecutor, id uint32, schema, view string) (bool, string, error) {
		require.Equal(t, sysview.InformationDBConst, schema)
		require.Equal(t, account, id)
		ddl, exists := created[id][strings.ToUpper(view)]
		return exists, ddl, nil
	})
	t.Cleanup(stub.Reset)
	statsDDL := strings.Replace(sysview.InformationSchemaStatisticsIndexOrderDDL, "CREATE VIEW ", "CREATE OR REPLACE VIEW ", 1)
	processlistDDL := strings.Replace(sysview.InformationSchemaProcesslistWithIDDDL, "CREATE VIEW ", "CREATE OR REPLACE VIEW ", 1)
	columnsDDL := strings.Replace(sysview.InformationSchemaColumnsDDL, "CREATE VIEW ", "CREATE OR REPLACE VIEW ", 1)
	tablesDDL := strings.Replace(sysview.InformationSchemaTablesCurrentDDL, "CREATE VIEW ", "CREATE OR REPLACE VIEW ", 1)
	names := map[string]string{
		columnsDDL:              "COLUMNS",
		tablesDDL:               "TABLES",
		catalog.HiveCatalogsDDL: catalog.HiveCatalogs,
		statsDDL:                "STATISTICS",
		processlistDDL:          "PROCESSLIST",
	}
	mp := mpool.MustNewZeroNoFixed()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	var writes []string
	tx := executor.NewMemTxnExecutor(func(sql string) (executor.Result, error) {
		if sql == "SELECT mo_ctl('cn', 'GetProtocolVersion', '')" {
			result := executor.NewMemResult([]types.Type{types.T_varchar.ToType()}, mp)
			result.NewBatchWithRowCount(1)
			value := fmt.Sprintf(`{"result":"cn0:%d"}`, defines.MORPCVersion126)
			require.NoError(t, executor.AppendStringRows(result, 0, []string{value}))
			return result.GetResult(), nil
		}
		name, ok := names[sql]
		require.True(t, ok, "unexpected migration SQL: %s", sql)
		if created[account] == nil {
			created[account] = make(map[string]string)
		}
		created[account][name] = sql
		writes = append(writes, name)
		return executor.Result{}, nil
	}, nil)
	for _, id := range []int32{0, 42, 42, 0} {
		require.NoError(t, Handler.HandleTenantUpgrade(t.Context(), id, tx))
	}
	require.Equal(t, []string{
		catalog.HiveCatalogs, "STATISTICS", "PROCESSLIST", "COLUMNS", "TABLES",
		catalog.HiveCatalogs, "STATISTICS", "PROCESSLIST", "COLUMNS", "TABLES",
	}, writes)
	for _, id := range []uint32{0, 42} {
		require.Equal(t, columnsDDL, created[id]["COLUMNS"])
		require.Equal(t, tablesDDL, created[id]["TABLES"])
	}
	require.EqualValues(t, 5, Handler.Metadata().VersionOffset)
}
