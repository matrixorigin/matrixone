// Copyright 2021 - 2025 Matrix Origin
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

package ddl

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"testing"

	_ "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

func TestTableFeatures(t *testing.T) {
	embed.RunBaseClusterTests(t, func(c embed.Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		schema := strings.ToLower(testutils.GetDatabaseName(t))
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		ctx := t.Context()
		_, err = db.ExecContext(ctx, "create database "+schema)
		require.NoError(t, err)
		defer func() {
			_, err := db.ExecContext(ctx, "drop database "+schema)
			require.NoError(t, err)
		}()
		table := schema + ".indexed"
		_, err = db.ExecContext(ctx, "create table "+table+" (id int primary key, b int, unique key(b))")
		require.NoError(t, err)
		tableExtra := func(key string) api.SchemaExtra {
			t.Helper()
			var payload string
			require.NoError(t, db.QueryRowContext(ctx, "select mo_ctl('cn', 'table-extra', ?)", key).Scan(&payload))
			var extra api.SchemaExtra
			require.NoError(t, json.Unmarshal([]byte(testutils.MustParseMOCtlResult(t, payload)), &extra))
			return extra
		}
		base := tableExtra(table)
		require.Len(t, base.IndexTables, 1)
		index := tableExtra(strconv.FormatUint(base.IndexTables[0], 10))
		require.Empty(t, index.IndexTables)
		require.NotZero(t, index.ParentTableID)
		require.True(t, features.IsIndexTable(index.FeatureFlag))
	})
}
