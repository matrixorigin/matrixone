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

	"github.com/golang/mock/gomock"
	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func TestShowMetaPasswordPolicy(t *testing.T) {
	for _, tc := range []struct {
		name                                            string
		policy, percent, length, mixed, digits, special int64
		reject                                          bool
	}{
		{"letters only", 0, 100, 8, 1, 1, 1, false},
		{"minimum length", 1, 50, 1024, 3, 8, 6, false},
		{"mixed case", 1, 0, 8, 128, 0, 0, false},
		{"maximum expansion", 1, 99, 8, 128, 128, 128, false},
		{"incompatible requirements", 1, 100, 8, 1, 1, 0, true},
		{"invalid configuration", 1, 101, 8, 1, 0, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := defines.AttachAccountId(t.Context(), sysAccountID)
			ctrl := gomock.NewController(t)
			ses := newSes(ctrl)
			t.Cleanup(ses.Close)
			initTestSessionSysVars(ses)
			ses.gSysVars.Set(ValidatePasswordVar, int8(1))
			ses.gSysVars.Set(ValidatePasswordCheckUserNameInPassword, int8(1))
			ses.gSysVars.Set(ValidatePasswordPolicy, tc.policy)
			ses.gSysVars.Set(ValidatePasswordCheckCasePercentage, tc.percent)
			ses.gSysVars.Set(ValidatePasswordLength, tc.length)
			ses.gSysVars.Set(ValidatePasswordMixedCount, tc.mixed)
			ses.gSysVars.Set(ValidatePasswordNumberCount, tc.digits)
			ses.gSysVars.Set(ValidatePasswordSpecialCharCount, tc.special)
			ses.SetMysqlResultSet(&MysqlResultSet{})
			bh := mock_frontend.NewMockBackgroundExec(ctrl)
			stub := gostub.StubFunc(&NewBackgroundExec, bh)
			defer stub.Reset()
			bh.EXPECT().Close()
			bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil)
			bh.EXPECT().GetExecResultSet().Return([]any{&MysqlResultSet{
				Data:    [][]any{{rootName, rootHost, userStatusUnlock, publicRoleName}},
				Columns: make([]Column, 4),
			}})
			err := showCreateUser(ctx, ses, &tree.ShowCreateUserStmt{})
			result := ses.GetMysqlResultSet()
			if tc.reject {
				require.ErrorContains(t, err, "password policy")
				require.NotContains(t, err.Error(), "'")
				require.Zero(t, result.GetRowCount())
				return
			}
			require.NoError(t, err)
			require.EqualValues(t, 1, result.GetRowCount())
			stmt, err := mysql.ParseOne(ctx, result.Data[0][0].(string), 1)
			require.NoError(t, err)
			defer stmt.Free()
			pwd, err := unboxExprStr(ctx, stmt.(*tree.CreateUser).Users[0].AuthOption.Str)
			require.NoError(t, err)
			require.True(t, validatePwd(ctx, pwd, ses, rootName, ses.GetUserName()) == nil,
				"replayed credential did not satisfy CREATE USER validation")
		})
	}
}
