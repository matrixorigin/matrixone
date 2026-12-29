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
