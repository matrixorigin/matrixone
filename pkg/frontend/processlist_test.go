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
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/frontend/constant"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace"
	"github.com/stretchr/testify/require"
)

func TestMySQLProcessListSession(t *testing.T) {
	start := time.Now().Add(-time.Minute)
	ses := Session{
		startedAt:     start,
		feSessionImpl: feSessionImpl{respr: NewMysqlResp(&internalProtocol{})},
	}
	require.Zero(t, ses.StatusSession(query.ProcessListFormat_MySQLProcessList).ConnID)
	ses.SetFromRealUser(true)
	snapshot := ses.StatusSession(query.ProcessListFormat_MySQLProcessList)
	require.Equal(t, "Sleep", snapshot.Command)
	require.Equal(t, start, snapshot.QueryStart)

	ses.beginProcessListCommand(COM_STMT_EXECUTE)
	beforeFinish := ses.processListSince
	info := strings.Repeat("界", 101)
	ses.setProcessListInfo(info)
	snapshot = ses.StatusSession(query.ProcessListFormat_MySQLProcessList)
	require.Equal(t, "Execute", snapshot.Command)
	require.Equal(t, beforeFinish, snapshot.QueryStart)
	require.Equal(t, strings.Repeat("界", 100), snapshot.Info)
	require.Equal(t, info, ses.StatusSession(query.ProcessListFormat_MySQLFullProcessList).Info)

	ses.finishProcessListCommand()
	snapshot = ses.StatusSession(query.ProcessListFormat_MySQLFullProcessList)
	require.Equal(t, "Sleep", snapshot.Command)
	require.Empty(t, snapshot.Info)
	require.False(t, snapshot.QueryStart.Before(beforeFinish))
	require.Equal(t, COM_STMT_EXECUTE, ses.GetCmd())
}

func TestMySQLProcessListDerivedStatement(t *testing.T) {
	const service = "processlist-derived-statement-test"
	InitServerLevelVars(service)
	t.Cleanup(func() { serverVarsMap.Delete(service) })
	setPu(service, config.NewParameterUnit(&config.FrontendParameters{LengthOfQueryPrinted: 1024}, nil, nil, nil))

	provider := motrace.GetTracerProvider()
	wasEnabled := provider.IsEnable()
	provider.SetEnable(false)
	t.Cleanup(func() { provider.SetEnable(wasEnabled) })

	for _, tc := range []struct {
		name, outerSQL, derivedSQL, sourceType string
	}{
		{"analyze", "analyze table t", "select approx_count_distinct(a) from t", constant.ExternSql},
		{"do", "do sleep(30)", "", constant.InternalSql},
		{"set variable", "set @x = (select sleep(30))", "", constant.InternalSql},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ses := &Session{
				startedAt:     time.Now(),
				feSessionImpl: feSessionImpl{service: service, respr: NewMysqlResp(&internalProtocol{})},
			}
			ses.SetFromRealUser(true)
			ses.beginProcessListCommand(COM_QUERY)
			defer ses.finishProcessListCommand()

			record := func(sql, astSQL, sourceType string) {
				t.Helper()
				stmt, err := mysql.ParseOne(context.Background(), astSQL, 1)
				require.NoError(t, err)
				cw := InitTxnComputationWrapper(ses, stmt, nil)
				defer cw.Free()
				_, err = RecordStatement(context.Background(), ses, nil, cw, time.Now(), sql, sourceType, true)
				require.NoError(t, err)
			}

			record(tc.outerSQL, tc.outerSQL, constant.ExternSql)
			outer := ses.StatusSession(query.ProcessListFormat_MySQLFullProcessList)
			require.Equal(t, tc.outerSQL, outer.Info)
			require.Equal(t, "Query", outer.Command)

			ses.ReplaceDerivedStmt(true)
			defer ses.ReplaceDerivedStmt(false)
			derivedAST := tc.derivedSQL
			if derivedAST == "" {
				derivedAST = "select sleep(30)"
			}
			record(tc.derivedSQL, derivedAST, tc.sourceType)
			for _, format := range []query.ProcessListFormat{
				query.ProcessListFormat_MySQLProcessList,
				query.ProcessListFormat_MySQLFullProcessList,
			} {
				snapshot := ses.StatusSession(format)
				require.Equal(t, outer.Command, snapshot.Command)
				require.Equal(t, outer.QueryStart, snapshot.QueryStart)
				require.Equal(t, outer.Info, snapshot.Info)
			}
		})
	}
}
