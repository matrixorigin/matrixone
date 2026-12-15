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
	"fmt"
	"math"
	"strconv"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

// Resolve historical definer names in the historical user catalog. Partial
// restore preserves the current user and role catalogs, so the ID must still
// identify the same principal before we can copy the historical name.
func validateDatabaseRoutinePrincipals(
	ctx context.Context, bh BackgroundExec, ts int64, account uint32, database, at, table string,
) error {
	identity := "creator"
	if table == "mo_user_defined_function" {
		identity = "owner"
	}
	query := fmt.Sprintf(
		"select distinct coalesce(cast(u.user_id as char), ''), r.definer, coalesce(cast(r.%s as char), '') "+
			"from mo_catalog.%s%s r left join mo_catalog.mo_user%s u on u.user_name = r.definer "+
			"where r.db = %s",
		identity, table, at, at, quoteSQLStringLiteral(database),
	)
	rows, err := getStringColsList(ctx, bh, query, 0, 1, 2)
	if err != nil {
		return err
	}
	users, roles := make(map[uint32]struct{}), make(map[uint32]struct{})
	for _, row := range rows {
		definerID, err := strconv.ParseUint(row[0], 10, 32)
		special := false
		if account == sysAccountID && row[0] == "" {
			_, _, tenant := isSpecialUser(row[1])
			special = authenticatedSpecialUser(tenant)
		}
		if !special {
			if err != nil {
				return moerr.NewInvalidInputNoCtxf("cannot restore database %s: historical routine definer cannot be established", database)
			}
			users[uint32(definerID)] = struct{}{}
		}
		if row[2] == "" && identity == "creator" {
			// Past CREATE PROCEDURE did not populate the nullable creator.
			continue
		}
		id, err := strconv.ParseUint(row[2], 10, 32)
		if err != nil {
			return moerr.NewInvalidInputNoCtxf("cannot restore database %s: invalid historical routine %s", database, identity)
		}
		if identity == "owner" {
			roles[uint32(id)] = struct{}{}
		} else if !special || id != math.MaxUint32 {
			users[uint32(id)] = struct{}{}
		}
	}
	currentUsers, err := restorePrincipalMap(ctx, bh, ts, account, "mo_user", "user_id", "user_name", users)
	if err != nil {
		return err
	}
	if len(currentUsers) != len(users) {
		return moerr.NewInvalidInputNoCtxf("cannot restore database %s: a routine definer or creator changed or no longer exists", database)
	}
	currentRoles, err := restorePrincipalMap(ctx, bh, ts, account, "mo_role", "role_id", "role_name", roles)
	if err != nil {
		return err
	}
	if len(currentRoles) != len(roles) {
		return moerr.NewInvalidInputNoCtxf("cannot restore database %s: a routine owner role no longer exists", database)
	}
	return nil
}
