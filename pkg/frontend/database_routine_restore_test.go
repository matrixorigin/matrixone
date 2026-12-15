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
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLockDatabaseRoutinePrincipalsAcrossRoleCatalogGenerations(t *testing.T) {
	const oldCatalog = "select cast(rel_id as char) from mo_catalog.mo_tables {MO_TS = 42} where account_id = 7 and reldatabase = 'mo_catalog' and relname = 'mo_role'"
	const currentCatalog = "select cast(rel_id as char) from mo_catalog.mo_tables where account_id = 7 and reldatabase = 'mo_catalog' and relname = 'mo_role' for update"

	for _, tc := range []struct {
		name    string
		roleID  uint32
		roleKey string
		rows    [][]interface{}
		wantErr string
	}{
		{name: "bootstrap public role", roleID: publicRoleID, roleKey: "1", rows: [][]interface{}{{"1", publicRoleName}}},
		{name: "reused ordinary role", roleID: 42, roleKey: "42", rows: [][]interface{}{{"42", "custom"}}, wantErr: "principal catalog was rebuilt"},
		{name: "duplicate role identity", roleID: 42, roleKey: "42", rows: [][]interface{}{{"42", "custom"}, {"42", "custom"}}, wantErr: "duplicate restore principal identity"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bh := &backgroundExecTest{}
			bh.init()
			bh.sql2result[oldCatalog] = newMrsForRestoreStringRows([]string{"rel_id"}, [][]interface{}{{"101"}})
			bh.sql2result[currentCatalog] = newMrsForRestoreStringRows([]string{"rel_id"}, [][]interface{}{{"102"}})
			const roleQuery = "select cast(role_id as char), role_name from mo_catalog.mo_role"
			oldRoles := roleQuery + " {MO_TS = 42} where role_id in (" + tc.roleKey + ")"
			currentRoles := roleQuery + " where role_id in (" + tc.roleKey + ") order by role_id for update"
			roleRows := newMrsForRestoreStringRows([]string{"role_id", "role_name"}, tc.rows)
			bh.sql2result[oldRoles] = roleRows
			bh.sql2result[currentRoles] = roleRows

			locked, err := lockDatabaseRoutinePrincipals(t.Context(), bh, 42, 7, "mo_role", "role_id", "role_name", map[uint32]struct{}{tc.roleID: {}})
			require.Equal(t, []string{oldCatalog, currentCatalog, oldRoles, currentRoles}, bh.executedSQLs)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				require.Nil(t, locked)
				return
			}
			require.NoError(t, err)
			require.Equal(t, map[uint32]uint32{tc.roleID: tc.roleID}, locked)
		})
	}
}
