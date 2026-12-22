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
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/testutil"
)

func TestDoCreatePitrDatabaseIdentity(t *testing.T) {
	const databaseName = "shared_34998"
	execErr := errors.New("database lookup failed")

	tests := []struct {
		name          string
		accountID     uint32
		scopedRows    [][]interface{}
		unscopedRows  [][]interface{}
		lookupErr     error
		invalidResult bool
		wantID        uint64
		wantErr       string
	}{
		{
			name:         "sys ignores other account rows and keeps its own id",
			accountID:    sysAccountID,
			scopedRows:   [][]interface{}{{uint64(11)}},
			unscopedRows: [][]interface{}{{uint64(11)}, {uint64(22)}, {uint64(33)}},
			wantID:       11,
		},
		{
			name:         "ordinary tenant keeps its own id",
			accountID:    7,
			scopedRows:   [][]interface{}{{uint64(44)}},
			unscopedRows: [][]interface{}{{uint64(44)}, {uint64(55)}, {uint64(66)}},
			wantID:       44,
		},
		{
			name:         "missing database preserves the existing error",
			accountID:    sysAccountID,
			scopedRows:   nil,
			unscopedRows: nil,
			wantErr:      "database shared_34998 does not exist",
		},
		{
			name:         "duplicate owner rows are rejected",
			accountID:    sysAccountID,
			scopedRows:   [][]interface{}{{uint64(11)}, {uint64(11)}},
			unscopedRows: [][]interface{}{{uint64(11)}, {uint64(11)}},
			wantErr:      "find 2 database records by name(shared_34998), expect only 1",
		},
		{
			name:      "exec error is propagated",
			accountID: sysAccountID,
			lookupErr: execErr,
		},
		{
			name:          "result type error is propagated",
			accountID:     sysAccountID,
			invalidResult: true,
			wantErr:       "it is not the type of result set",
		},
		{
			name:         "decode error is propagated",
			accountID:    sysAccountID,
			scopedRows:   [][]interface{}{{"not-a-number"}},
			unscopedRows: [][]interface{}{{"not-a-number"}},
			wantErr:      "invalid syntax",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ses, bh, ctx := newPitrLifecycleTestSession(t)
			accountName := sysAccountName
			roleName := moAdminRoleName
			if tt.accountID != sysAccountID {
				accountName = "account_34998"
				roleName = accountAdminRoleName
			}
			ses.SetTenantInfo(&TenantInfo{
				Tenant:        accountName,
				User:          rootName,
				DefaultRole:   roleName,
				TenantID:      tt.accountID,
				UserID:        rootID,
				DefaultRoleID: moAdminRoleID,
			})
			ctx = defines.AttachAccountId(ctx, tt.accountID)

			admission := &recordingAdmissionLockOps{proc: testutil.NewProc(t), bh: bh}
			stub := gostub.Stub(&beginLifecycleAdmission,
				func(context.Context, *Session, BackgroundExec) (lifecycleAdmissionLockOps, error) {
					return admission, nil
				})
			t.Cleanup(stub.Reset)

			const pitrName = "pitr_34998"
			checkSQL, err := getSqlForCheckPitr(ctx, pitrName, uint64(tt.accountID))
			require.NoError(t, err)
			bh.sql2result[checkSQL] = newMrsForPitrRecord(nil)
			stmt := &tree.CreatePitr{
				Name:         pitrName,
				Level:        tree.PITRLEVELDATABASE,
				DatabaseName: databaseName,
				PitrValue:    1,
				PitrUnit:     "h",
			}
			dupSQL := getSqlForCheckPitrDup(accountName, uint64(tt.accountID), stmt)
			bh.sql2result[dupSQL] = newMrsForPitrRecord(nil)

			unscopedSQL, err := getSqlForCheckDatabase(ctx, databaseName)
			require.NoError(t, err)
			scopedSQL, err := getSqlForCheckDatabaseByAccount(ctx, databaseName)
			require.NoError(t, err)
			bh.sql2result[unscopedSQL] = newMrsForPitrRecord(tt.unscopedRows)
			bh.sql2result[scopedSQL] = newMrsForPitrRecord(tt.scopedRows)
			if tt.lookupErr != nil {
				bh.sql2err[unscopedSQL] = tt.lookupErr
				bh.sql2err[scopedSQL] = tt.lookupErr
			}
			if tt.invalidResult {
				bh.beforeExec = func(sql string) {
					if sql == unscopedSQL || sql == scopedSQL {
						bh.resultSets = []interface{}{"not an ExecResult"}
					} else {
						bh.resultSets = nil
					}
				}
			}

			systemPitrSQL := fmt.Sprintf(getPitrFormat+" where pitr_name = '%s';", SYSMOCATALOGPITR)
			bh.sql2result[systemPitrSQL] = newMrsForPitrRecord([][]interface{}{{
				"018ee4cd-5991-7caa-b75d-f9290144bd9f",
				SYSMOCATALOGPITR,
				uint64(sysAccountID),
				time.Now().UnixNano(),
				time.Now().UnixNano(),
				"database",
				uint64(sysAccountID),
				sysAccountName,
				"mo_catalog",
				"",
				uint64(1),
				uint8(1),
				"h",
			}})

			err = doCreatePitr(ctx, ses, stmt)
			inserts := make([]string, 0, 1)
			for _, sql := range bh.executedSQLs {
				if strings.HasPrefix(sql, "insert into mo_catalog.mo_pitr(") {
					inserts = append(inserts, sql)
				}
			}

			if tt.wantErr != "" || tt.lookupErr != nil {
				require.Error(t, err)
				if tt.lookupErr != nil {
					require.ErrorIs(t, err, tt.lookupErr)
				} else {
					require.Contains(t, err.Error(), tt.wantErr)
				}
				require.Empty(t, inserts, "lookup failures must not write PITR metadata")
				require.Contains(t, bh.executedSQLs, "rollback;")
				require.NotContains(t, bh.executedSQLs, "commit;")
				return
			}

			require.NoError(t, err)
			require.Len(t, inserts, 1)
			require.Contains(t, inserts[0], fmt.Sprintf(", %d, 1, 'h',", tt.wantID))
			require.Contains(t, bh.executedSQLs, scopedSQL)
			require.NotContains(t, bh.executedSQLs, unscopedSQL)
			require.Contains(t, bh.executedSQLs, "commit;")
			require.NotContains(t, bh.executedSQLs, "rollback;")
		})
	}
}
