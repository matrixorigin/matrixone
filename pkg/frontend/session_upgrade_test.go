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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/require"
)

type loginTenantUpgradeService struct {
	MockBaseService
	check func(context.Context, int64) error
}

func (s *loginTenantUpgradeService) GetFinalVersion() string { return "4.0.8" }

func (s *loginTenantUpgradeService) CheckTenantUpgrade(ctx context.Context, tenantID int64) error {
	return s.check(ctx, tenantID)
}

func TestSessionMaybeUpgradeTenant(t *testing.T) {
	for _, test := range []struct {
		name    string
		version string
		check   bool
		fail    bool
	}{
		{name: "older_account", version: "4.0.7", check: true},
		{name: "matching_hint_still_checks_catalog", version: "4.0.8", check: true},
		{name: "newer_account_on_old_cn", version: "4.0.9"},
		{name: "upgrade_failure_rejects_login", version: "4.0.7", check: true, fail: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			calls := 0
			wantErr := moerr.NewInternalErrorNoCtx("tenant upgrade failed")
			base := &loginTenantUpgradeService{check: func(ctx context.Context, tenantID int64) error {
				calls++
				require.Equal(t, t.Context(), ctx)
				require.Equal(t, int64(11), tenantID)
				if test.fail {
					return wantErr
				}
				return nil
			}}
			ses := &Session{rm: &RoutineManager{baseService: base}}
			err := ses.MaybeUpgradeTenant(t.Context(), test.version, 11)
			if test.fail {
				require.ErrorIs(t, err, wantErr)
			} else {
				require.NoError(t, err)
			}
			if test.check {
				require.Equal(t, 1, calls)
			} else {
				require.Zero(t, calls)
			}
		})
	}
}

func TestUpgradeRestoreTarget(t *testing.T) {
	const lookup = getAccountIdNamesSql + " and account_name = 'acc'"
	upgradeErr := moerr.NewInternalErrorNoCtx("upgrade failed")
	for _, test := range []struct {
		name    string
		tenant  uint32
		target  string
		missing bool
		want    []int64
	}{
		{name: "to another account", target: "acc", want: []int64{7}},
		{name: "no target", want: nil},
		{name: "not sys", tenant: 5, target: "acc", want: nil},
		{name: "unknown target", target: "acc", missing: true, want: nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			var upgraded []int64
			ses := newTestSession(t)
			defer ses.Close()
			ses.rm = &RoutineManager{baseService: &loginTenantUpgradeService{check: func(_ context.Context, id int64) error {
				upgraded = append(upgraded, id)
				return upgradeErr
			}}}
			name := sysAccountName
			if test.tenant != 0 {
				name = "other"
			}
			ses.SetTenantInfo(&TenantInfo{Tenant: name, TenantID: test.tenant})
			bh := &backgroundExecTest{}
			bh.init()
			var rows [][]interface{}
			if !test.missing {
				rows = [][]interface{}{{int64(7)}}
			}
			bh.sql2result[lookup] = newMrsForAccountID(rows)
			err := upgradeRestoreTarget(t.Context(), ses, bh, &tree.RestoreSnapShot{ToAccountName: tree.Identifier(test.target)})
			require.Equal(t, test.want, upgraded)
			if test.want != nil {
				require.ErrorIs(t, err, upgradeErr)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

// If it is not known whether the target exists, the restore must not begin: it
// could find the account later and restore into a catalog that is not upgraded.
func TestRestoreStopsIfTargetLookupFails(t *testing.T) {
	const lookup = getAccountIdNamesSql + " and account_name = 'acc'"
	lookupErr := moerr.NewInternalErrorNoCtx("lookup failed")
	for _, test := range []struct {
		name string
		fail func(*backgroundExecTest)
		want error
	}{
		{"query", func(bh *backgroundExecTest) { bh.sql2err = map[string]error{lookup: lookupErr} }, lookupErr},
		{"result", func(bh *backgroundExecTest) {
			bh.sql2result[lookup] = newMrsForAccountID([][]interface{}{{"not a number"}})
		}, nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			ses := newTestSession(t)
			defer ses.Close()
			ses.rm = &RoutineManager{baseService: &loginTenantUpgradeService{check: func(context.Context, int64) error {
				t.Error("upgrade of an unknown account")
				return nil
			}}}
			ses.SetTenantInfo(&TenantInfo{Tenant: sysAccountName})
			bh := &backgroundExecTest{}
			bh.init()
			test.fail(bh)
			stub := gostub.StubFunc(&NewBackgroundExec, bh)
			defer stub.Reset()
			_, err := doRestoreSnapshot(t.Context(), ses, &tree.RestoreSnapShot{ToAccountName: "acc"})
			require.Error(t, err)
			if test.want != nil {
				require.ErrorIs(t, err, test.want)
			}
			require.Equal(t, []string{lookup}, bh.executedSQLs)
		})
	}
}

func newMrsForAccountID(rows [][]interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}
	col := &MysqlColumn{}
	col.SetName("account_id")
	col.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
	mrs.AddColumn(col)
	for _, row := range rows {
		mrs.AddRow(row)
	}
	return mrs
}
