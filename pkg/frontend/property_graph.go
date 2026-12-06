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
	"fmt"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// bindPropertyGraphGrant turns GRANT or REVOKE ... ON PROPERTY GRAPH into the
// same statement on the graph's relation. A graph is a relation of its
// database, so its grants are table grants: they are stored, checked, shown,
// dropped with the graph and restored exactly as the grants of a table or a
// view. The PROPERTY GRAPH form only adds the check that the name is a graph
// and that the privilege is one a graph has.
func bindPropertyGraphGrant(ctx context.Context, ses *Session, stmt tree.Statement) error {
	var objType *tree.ObjectType
	var level *tree.PrivilegeLevel
	var privileges []*tree.Privilege
	switch st := stmt.(type) {
	case *tree.Grant:
		if st.Typ == tree.GrantTypePrivilege {
			objType, level, privileges = &st.GrantPrivilege.ObjType, st.GrantPrivilege.Level, st.GrantPrivilege.Privileges
		}
	case *tree.GrantPrivilege:
		objType, level, privileges = &st.ObjType, st.Level, st.Privileges
	case *tree.Revoke:
		if st.Typ == tree.RevokeTypePrivilege {
			objType, level, privileges = &st.RevokePrivilege.ObjType, st.RevokePrivilege.Level, st.RevokePrivilege.Privileges
		}
	case *tree.RevokePrivilege:
		objType, level, privileges = &st.ObjType, st.Level, st.Privileges
	}
	if objType == nil || *objType != tree.OBJECT_TYPE_PROPERTY_GRAPH {
		return nil
	}
	database := ses.GetDatabaseName()
	switch {
	case level == nil:
		return moerr.NewInvalidInput(ctx, "expected a named property graph")
	case level.Level == tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE:
		database = level.DbName
	case level.Level != tree.PRIVILEGE_LEVEL_TYPE_TABLE:
		return moerr.NewInvalidInput(ctx, "expected a named property graph")
	}
	if database == "" {
		return moerr.NewNoDB(ctx)
	}
	for _, privilege := range privileges {
		if privilege.Type != tree.PRIVILEGE_TYPE_STATIC_SELECT {
			return moerr.NewInvalidInput(ctx, "only SELECT can be granted on a property graph")
		}
	}
	account, err := defines.GetAccountId(ctx)
	if err != nil {
		return err
	}
	bh := ses.GetBackgroundExec(ctx)
	defer bh.Close()
	rows, err := getStringColsList(ctx, bh, fmt.Sprintf(
		"select relname from %s.mo_tables where account_id = %d and reldatabase = %s and relname = %s and relkind = %s",
		moCatalog, account, quoteSQLStringLiteral(database), quoteSQLStringLiteral(level.TabName),
		quoteSQLStringLiteral(catalog.SystemGraphRel)), 0)
	if err != nil {
		return err
	}
	if len(rows) == 0 {
		return moerr.NewInvalidInputf(ctx, "unknown property graph %s.%s", database, level.TabName)
	}
	*objType = tree.OBJECT_TYPE_TABLE
	return nil
}
