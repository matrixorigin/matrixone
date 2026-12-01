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
	"strconv"
	"strings"

	"github.com/tidwall/btree"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"
)

func (tenant *TenantInfo) ownsOrAdministersGraph(ownerID uint32) bool {
	return tenant != nil && (tenant.GetUserID() == ownerID || tenant.IsAdminRole())
}

func (ses *Session) skipGraphPrivilegeCheck() bool {
	return getPu(ses.GetService()).SV.SkipCheckPrivilege || ses.skipAuthForSpecialUser()
}

func authenticateShowCreateGraph(ctx context.Context, ses *Session, ddl plan.PropertyGraphDDL) (bool, statistic.StatsArray, error) {
	var stats statistic.StatsArray
	stats.Reset()
	if ses.skipGraphPrivilegeCheck() {
		return true, stats, nil
	}
	tenant := ses.GetTenantInfo()
	if tenant == nil {
		return false, stats, nil
	}
	if tenant.ownsOrAdministersGraph(ddl.OwnerID) {
		return validateActiveRoleGrantForAuthorization(ctx, ses)
	}
	priv := &privilege{objType: objectTypePropertyGraph}
	convertPrivilegeTipsToPrivilege(priv, privilegeTipsArray{{
		typ: PrivilegeTypeSelect, objType: objectTypePropertyGraph, tableName: ddl.ID,
	}})
	return determineUserHasPrivilegeSet(ctx, ses, priv)
}

func graphCreateSourcePrivileges(database string, stmt *tree.CreatePropertyGraph) *privilege {
	tables := stmt.BaseTableNames()
	tips := make(privilegeTipsArray, 0, len(tables))
	for _, table := range tables {
		tips = append(tips, privilegeTips{
			typ: PrivilegeTypeSelect, objType: objectTypeTable,
			databaseName: database, tableName: table,
			isClusterTable: isClusterTable(database, table), clusterTableOperation: clusterTableSelect,
		})
	}
	priv := &privilege{objType: objectTypeTable}
	convertPrivilegeTipsToPrivilege(priv, tips)
	return priv
}

// The grant key is the creation UUID. A replacement graph and a same-name
// table have independent grants. Writers lock the database and then the graph
// in the same transaction as the grant change.
func resolveGraphGrantTarget(ctx context.Context, ses FeSession, bh BackgroundExec, level tree.PrivilegeLevel, lock bool) (string, error) {
	db := level.DbName
	switch level.Level {
	case tree.PRIVILEGE_LEVEL_TYPE_TABLE:
		db = ses.GetDatabaseName()
	case tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE:
	default:
		return "", moerr.NewInvalidInput(ctx, "expected a named property graph")
	}
	id, err := getDatabaseOrTableIdWithLock(ctx, bh, true, db, "", lock)
	if err != nil {
		return "", err
	}
	query := fmt.Sprintf("select cast(graph_id as varchar) from mo_catalog.mo_property_graphs where database_id=%d and graph_name=%s", id, sqlquote.String(level.TabName))
	if lock {
		query += " for update"
	}
	bh.ClearExecResultSet()
	if err = bh.Exec(ctx, query); err != nil {
		return "", err
	}
	rows, err := getResultSet(ctx, bh)
	if err != nil {
		return "", err
	}
	if !execResultArrayHasData(rows) {
		return "", moerr.NewInvalidInputf(ctx, "unknown property graph %s.%s", db, level.TabName)
	}
	return rows[0].GetString(ctx, 0, 0)
}

func graphGrantOptionRoles(ctx context.Context, ses FeSession, bh BackgroundExec, level tree.PrivilegeLevel) (*btree.Set[int64], error) {
	id, err := resolveGraphGrantTarget(ctx, ses, bh, level, false)
	if err != nil {
		return nil, err
	}
	return graphGrantOptionRolesByID(ctx, bh, id)
}

func graphGrantOptionRolesByID(ctx context.Context, bh BackgroundExec, id string) (*btree.Set[int64], error) {
	bh.ClearExecResultSet()
	if err := bh.Exec(ctx, "select role_id from mo_catalog.mo_property_graph_grants where with_grant_option and graph_id="+sqlquote.String(id)); err != nil {
		return nil, err
	}
	rows, err := getResultSet(ctx, bh)
	if err != nil {
		return nil, err
	}
	roles := &btree.Set[int64]{}
	if execResultArrayHasData(rows) {
		for i := uint64(0); i < rows[0].GetRowCount(); i++ {
			role, err := rows[0].GetInt64(ctx, i, 0)
			if err != nil {
				return nil, err
			}
			roles.Insert(role)
		}
	}
	return roles, nil
}

// DROP ROLE removes grants in the same transaction as the role row. Hold a
// shared lock on each principal until commit so a concurrent drop cannot
// finish cleanup before a grant referencing the old role ID is inserted.
func lockGraphGrantRoles(ctx context.Context, bh BackgroundExec, grantor uint32, grantees []*verifiedRole) error {
	ids := &btree.Set[int64]{}
	ids.Insert(int64(grantor))
	for _, role := range grantees {
		ids.Insert(role.id)
	}
	values := make([]string, 0, ids.Len())
	for _, id := range ids.Keys() {
		values = append(values, strconv.FormatInt(id, 10))
	}
	bh.ClearExecResultSet()
	if err := bh.Exec(ctx, "select role_id from mo_catalog.mo_role where role_id in ("+strings.Join(values, ",")+") order by role_id for share"); err != nil {
		return err
	}
	rows, err := getResultSet(ctx, bh)
	if err != nil {
		return err
	}
	if !execResultArrayHasData(rows) || rows[0].GetRowCount() != uint64(ids.Len()) {
		return moerr.NewInvalidInput(ctx, "a property graph grant role no longer exists")
	}
	return nil
}

func updateGraphPrivileges(ctx context.Context, ses FeSession, bh BackgroundExec, level tree.PrivilegeLevel, roles []*verifiedRole, grant, withOption bool) error {
	tenant := ses.GetTenantInfo()
	grantor := tenant.GetDefaultRoleID()
	if grant {
		if err := lockGraphGrantRoles(ctx, bh, grantor, roles); err != nil {
			return err
		}
	}
	id, err := resolveGraphGrantTarget(ctx, ses, bh, level, true)
	if err != nil {
		return err
	}
	// Authorization and execution may observe different catalog snapshots.
	// Recheck delegation against the locked creation before publishing a grant.
	if grant && !tenant.IsAdminRole() {
		grantable, err := graphGrantOptionRolesByID(ctx, bh, id)
		if err != nil {
			return err
		}
		active := &btree.Set[int64]{}
		active.Insert(int64(tenant.GetDefaultRoleID()))
		if err = loadAllSecondaryRoles(ctx, bh, tenant, active); err != nil {
			return err
		}
		if err = expandRoleSetWithInheritedRoles(ctx, bh, active); err != nil {
			return err
		}
		if !setIsIntersected(active, grantable) {
			return moerr.NewInvalidInput(ctx, "do not have privilege to grant SELECT on property graph")
		}
	}
	for _, role := range roles {
		if role == nil {
			continue // REVOKE IF EXISTS can skip a missing role.
		}
		query := fmt.Sprintf("delete from mo_catalog.mo_property_graph_grants where graph_id=%s and role_id=%d", sqlquote.String(id), role.id)
		if grant {
			query = fmt.Sprintf("insert into mo_catalog.mo_property_graph_grants (graph_id,role_id,grantor_role_id,with_grant_option) values (%s,%d,%d,%t) on duplicate key update with_grant_option=with_grant_option or %t", sqlquote.String(id), role.id, grantor, withOption, withOption)
		} else if !tenant.IsAdminRole() {
			// A delegating role may withdraw only its own grant. Administrators
			// retain MatrixOne's ability to withdraw all grants to the recipient.
			query += fmt.Sprintf(" and grantor_role_id=%d", grantor)
		}
		bh.ClearExecResultSet()
		if err := bh.Exec(ctx, query); err != nil {
			return err
		}
	}
	return nil
}

func graphSelectForRole(ctx context.Context, bh BackgroundExec, roleID int64, id string) (bool, error) {
	account, err := defines.GetAccountId(ctx)
	if err != nil {
		return false, err
	}
	if (account == sysAccountID && roleID == moAdminRoleID) || (account != sysAccountID && roleID == accountAdminRoleID) {
		return true, nil
	}
	bh.ClearExecResultSet()
	err = bh.Exec(ctx, fmt.Sprintf("select 1 from mo_catalog.mo_property_graph_grants where graph_id=%s and role_id=%d", sqlquote.String(id), roleID))
	if err != nil {
		return false, err
	}
	rows, err := getResultSet(ctx, bh)
	return execResultArrayHasData(rows), err
}
