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

package frontend

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

// The earlier preflight is not the only caller-side protection: recreateTable
// must stop before any destructive DDL when its own dependency query fails or
// when explicit table restore discovers a live reference. Bulk restore keeps
// its existing skip behavior, and ordinary tables still follow the DDL path.
func TestRecreateTableForeignKeyGuard(t *testing.T) {
	const account uint32 = 7
	const snapshotTs int64 = 42
	const dbName = "app"
	const tblName = "parent"
	catalogErr := errors.New("FK catalog read failed")
	masterSQL := "select db_name, table_name from mo_catalog.mo_foreign_keys where refer_db_name = 'app' and refer_table_name = 'parent'"
	tbl := &tableInfo{dbName: dbName, tblName: tblName, relKind: catalog.SystemOrdinaryRel}

	for _, level := range []struct {
		name  string
		value tree.CloneLevelType
	}{
		{"table", tree.RestoreCloneLevelTable},
		{"database", tree.RestoreCloneLevelDatabase},
		{"account", tree.RestoreCloneLevelAccount},
		{"cluster", tree.RestoreCloneLevelCluster},
	} {
		for _, tc := range []struct {
			name    string
			rows    int
			readErr error
		}{
			{name: "catalog error", readErr: catalogErr},
			{name: "single reference", rows: 1},
			{name: "multiple references", rows: 3},
			{name: "no references"},
		} {
			t.Run(level.name+"/"+tc.name, func(t *testing.T) {
				ctx := context.WithValue(defines.AttachAccountId(t.Context(), account), tree.CloneLevelCtxKey{}, level.value)
				bh := &backgroundExecTest{}
				bh.init()
				if tc.readErr != nil {
					bh.sql2err[masterSQL] = tc.readErr
				} else {
					var rows [][]interface{}
					for i := 0; i < tc.rows; i++ {
						rows = append(rows, []interface{}{dbName, fmt.Sprintf("child%d", i)})
					}
					bh.sql2result[masterSQL] = newMrsForRestoreStringRows([]string{"db_name", "table_name"}, rows)
				}

				err := recreateTable(ctx, "", bh, "snapshot", tbl, account, account, snapshotTs)
				if tc.readErr != nil {
					require.ErrorIs(t, err, tc.readErr)
				} else if tc.rows > 0 && level.value == tree.RestoreCloneLevelTable {
					require.EqualError(t, err, "not supported: can not restore table 'app.parent' referenced by some foreign key constraint")
				} else {
					require.NoError(t, err)
				}

				wantSQL := []string{masterSQL}
				if tc.readErr == nil && tc.rows == 0 {
					wantSQL = append(wantSQL, useDatabaseSQL(dbName), dropTableIfExistsSQL("", tblName), restoreTableDataByTsSQL(dbName, tblName, snapshotTs))
				}
				require.Equal(t, wantSQL, bh.executedSQLs)
				require.Len(t, bh.executionAccountIDs, len(wantSQL))
				for _, gotAccount := range bh.executionAccountIDs {
					require.Equal(t, account, gotAccount)
				}
			})
		}
	}
}
