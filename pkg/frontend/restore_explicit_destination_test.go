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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestRestoreExplicitDestinationPrivileges(t *testing.T) {
	ctx := context.Background()
	// These are supported source/snapshot pairs. For partial restores, a
	// different destination is never allowed. For ACCOUNT restores, a system
	// caller can restore a regular tenant to a different regular tenant.
	for _, caller := range []string{"sys", "regular"} {
		for _, source := range []string{"sys", "regular", "other"} {
			for _, target := range []string{"", "sys", "regular", "other", "absent"} {
				for _, scope := range []tree.RestoreLevel{tree.RESTORELEVELACCOUNT, tree.RESTORELEVELDATABASE, tree.RESTORELEVELTABLE} {
					for _, level := range []string{"cluster", "account", "database", "table"} {
						name := fmt.Sprintf("%s/%s/%s/%s/%s", caller, source, target, scope.String(), level)
						t.Run(name, func(t *testing.T) {
							ses := &Session{feSessionImpl: feSessionImpl{tenant: &TenantInfo{Tenant: caller}}}
							sp := &snapshotRecord{level: level, accountName: source, databaseName: "db", tableName: "tab"}
							stmt := &tree.RestoreSnapShot{Level: scope, AccountName: tree.Identifier(source), DatabaseName: "db", TableName: "tab", ToAccountName: tree.Identifier(target)}
							// Truth table for requests known to be valid/invalid at privilege admission.
							// Account-existence lookup, actual object restore, and snapshot identity
							// are separate from the admission predicate.
							allowed := false
							switch scope {
							case tree.RESTORELEVELACCOUNT:
								allowed = (level == "account" || level == "cluster") && (caller == "sys" || (source != "sys" && target == ""))
								if target == "sys" && source != "sys" {
									allowed = false
								}
								if source == "sys" && target != "" && target != "sys" && level != "cluster" {
									allowed = false
								}
							case tree.RESTORELEVELDATABASE:
								allowed = source == caller && (level == "account" || level == "database") && (target == "" || target == source)
							case tree.RESTORELEVELTABLE:
								allowed = source == caller && level != "cluster" && (target == "" || target == source)
							}
							err := checkRestorePriv(ctx, ses, sp, stmt)
							if allowed {
								require.NoError(t, err)
							} else {
								require.Error(t, err)
							}
						})
					}
				}
			}
		}
	}
}

func TestRestoreSystemClusterSnapshotDestinationID(t *testing.T) {
	ctx := context.Background()
	ses := &Session{feSessionImpl: feSessionImpl{tenant: &TenantInfo{Tenant: "sys"}}}
	stmt := &tree.RestoreSnapShot{Level: tree.RESTORELEVELACCOUNT, AccountName: "sys", ToAccountName: "target"}
	snapshot := snapshotRecord{level: tree.RESTORELEVELCLUSTER.String()}
	q := getAccountIdNamesSql + " and account_name = 'target'"
	bh := &backgroundExecTest{}
	bh.init()
	bh.sql2result[q] = newMrsForGetAllAccounts([][]interface{}{{int64(123), "target", "open", int64(1), nil}})
	from, to, err := getFromAccountIdAndToAccountId(ctx, ses, bh, stmt, snapshot)
	require.NoError(t, err)
	require.Equal(t, uint32(0), from)
	require.Equal(t, uint32(123), to)
	bh = &backgroundExecTest{}
	bh.init()
	bh.sql2err[q] = fmt.Errorf("lookup failure")
	_, _, err = getFromAccountIdAndToAccountId(ctx, ses, bh, stmt, snapshot)
	require.ErrorContains(t, err, "lookup failure")
	stmt.ToAccountName = "sys"
	from, to, err = getFromAccountIdAndToAccountId(ctx, ses, nil, stmt, snapshot)
	require.NoError(t, err)
	require.Equal(t, uint32(0), from)
	require.Equal(t, uint32(0), to)
}

// Partial restore admission must never replace explicit destination identity.
// Vary real scope boundaries independently of the destination: caller/source,
// historical owner, level, protected DB, and snapshot DB/table identity.
func TestRestoreExplicitDestinationPartialIdentity(t *testing.T) {
	ctx := context.Background()
	type scopeCase struct {
		level                       tree.RestoreLevel
		historical, database, table string
	}
	scopes := make([]scopeCase, 0, 27)
	for _, historical := range []string{"cluster", "account", "database", "table"} {
		for _, database := range []string{"db", "different", "mo_catalog"} {
			scopes = append(scopes, scopeCase{tree.RESTORELEVELDATABASE, historical, database, ""})
			scopes = append(scopes, scopeCase{tree.RESTORELEVELTABLE, historical, database, "tab"})
			if historical == "table" {
				scopes = append(scopes, scopeCase{tree.RESTORELEVELTABLE, historical, database, "different"})
			}
		}
	}
	for _, caller := range []string{"sys", "regular", "other"} {
		for _, source := range []string{"sys", "regular", "other"} {
			for _, destination := range []string{"", "sys", "regular", "other", "absent"} {
				for _, owner := range []string{source, "unrelated"} {
					for _, sc := range scopes {
						name := fmt.Sprintf("%s/%s/%s/%s/%s/%s/%s/%s", caller, source, destination, owner, sc.level, sc.historical, sc.database, sc.table)
						t.Run(name, func(t *testing.T) {
							ses := &Session{feSessionImpl: feSessionImpl{tenant: &TenantInfo{Tenant: caller}}}
							sp := &snapshotRecord{level: sc.historical, accountName: owner, databaseName: "db", tableName: "tab"}
							stmt := &tree.RestoreSnapShot{Level: sc.level, AccountName: tree.Identifier(source), DatabaseName: tree.Identifier(sc.database), TableName: tree.Identifier(sc.table), ToAccountName: tree.Identifier(destination)}
							// The independent contract: partial restores are local
							// to the historical owner; the snapshot must cover the
							// requested object, and system catalogs are excluded.
							covers := false
							switch sc.historical {
							case "account":
								covers = true
							case "database":
								covers = sc.database == "db"
							case "table":
								covers = sc.level == tree.RESTORELEVELTABLE && sc.database == "db" && sc.table == "tab"
							}
							localScope := caller == source && owner == source && covers && sc.database != "mo_catalog"
							localTarget := destination == "" || destination == source
							err := checkRestorePriv(ctx, ses, sp, stmt)
							if localScope && localTarget {
								require.NoError(t, err)
							} else if localScope {
								require.ErrorContains(t, err, "cross-account restore requires account level")
							} else {
								require.Error(t, err)
							}
						})
					}
				}
			}
		}
	}
}
