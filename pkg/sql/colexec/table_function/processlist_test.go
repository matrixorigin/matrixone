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

package table_function

import (
	"context"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/pb/status"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestMySQLProcessListRows(t *testing.T) {
	proc := testutil.NewProc(t)
	tf := &TableFunction{Attrs: []string{"id", "time", "db", "info"}}
	tf.ctr.retSchema = []types.Type{
		types.T_int64.ToType(), types.T_int32.ToType(), types.T_varchar.ToType(), types.T_varchar.ToType(),
	}
	s := &processlistState{}
	s.startPreamble(tf, proc, 0)
	defer s.free(tf, proc, false, nil)
	sessions := []*status.Session{
		{SessionID: "internal-without-client-id"},
		{ConnID: 42, QueryStart: time.Now().Add(-3 * time.Second), DB: "db1", Info: "select 1"},
		{ConnID: 43, QueryStart: time.Now().Add(time.Minute)},
		{ConnID: 44},
	}
	require.NoError(t, s.fillMySQLRows(tf, proc, sessions))
	require.Equal(t, 3, s.batch.RowCount())
	require.Equal(t, []int64{42, 43, 44}, vector.MustFixedColWithTypeCheck[int64](s.batch.Vecs[0]))

	elapsed := vector.MustFixedColWithTypeCheck[int32](s.batch.Vecs[1])
	require.GreaterOrEqual(t, elapsed[0], int32(3))
	require.Zero(t, elapsed[1])
	require.True(t, s.batch.Vecs[1].GetNulls().Contains(2))
	require.Equal(t, "db1", s.batch.Vecs[2].GetStringAt(0))
	require.True(t, s.batch.Vecs[2].GetNulls().Contains(1))
	require.Equal(t, "select 1", s.batch.Vecs[3].GetStringAt(0))
	require.True(t, s.batch.Vecs[3].GetNulls().Contains(1))
}

type processListClient struct {
	mockQueryService
}

func (*processListClient) NewRequest(method query.CmdMethod) *query.Request {
	return &query.Request{CmdMethod: method}
}

func (*processListClient) SendMessage(ctx context.Context, addr string, req *query.Request) (*query.Response, error) {
	if req.CmdMethod != query.CmdMethod_ShowProcessList || req.ShowProcessListRequest == nil {
		return nil, moerr.NewInternalError(ctx, "missing process list request")
	}
	switch addr {
	case "offline", "down":
		return nil, moerr.NewBackendCannotConnectNoCtx()
	case "denied":
		return nil, moerr.NewInternalError(ctx, "access denied")
	case "malformed":
		return &query.Response{}, nil
	case "timeout":
		return nil, context.DeadlineExceeded
	}
	list := &query.ShowProcessListResponse{}
	if addr == "healthy" {
		list.Sessions = []*status.Session{
			{Account: "other", ConnID: 2, SessionStart: time.Unix(2, 0)},
			{Account: "tenant", ConnID: 1, SessionStart: time.Unix(1, 0)},
		}
	}
	return &query.Response{ShowProcessListResponse: list}, nil
}

func newProcessListProc(ctx context.Context, tenant string) *process.Process {
	return &process.Process{
		Ctx: ctx,
		Base: &process.BaseProcess{
			SessionInfo: process.SessionInfo{Account: tenant},
			QueryClient: &processListClient{},
		},
	}
}

func TestProcessListPartialResults(t *testing.T) {
	for _, tc := range []struct {
		tenant string
		format query.ProcessListFormat
		want   []uint32
	}{
		{"sys", query.ProcessListFormat_MySQLFullProcessList, []uint32{1, 2}},
		{"tenant", query.ProcessListFormat_MySQLProcessList, []uint32{1}},
		{"empty", query.ProcessListFormat_MySQLProcessList, nil},
	} {
		t.Run(tc.tenant, func(t *testing.T) {
			proc := newProcessListProc(t.Context(), tc.tenant)
			warnings := process.NewWarningDiagnosticBatch(8, true, process.NewWarningDiagnosticBudget(4096))
			defer warnings.Discard()
			proc.SetWarningDiagnosticBatch(warnings)
			healthy, err := fetchSessions(proc, []string{"healthy"}, tc.format)
			require.NoError(t, err)
			require.False(t, warnings.Warned())
			got, err := fetchSessions(proc, []string{"offline", "healthy", "down"}, tc.format)
			require.NoError(t, err)
			require.Equal(t, healthy, got)
			require.Len(t, got, len(tc.want))
			for i, id := range tc.want {
				require.EqualValues(t, id, got[i].ConnID)
			}
			total, records, budget, charge, _ := warnings.Take()
			defer budget.Release(charge)
			require.EqualValues(t, 1, total)
			require.Len(t, records, 1)
			require.Equal(t, moerr.ErrServiceUnavailable, records[0].Code)
			require.Contains(t, records[0].Message, "2 of 3 CNs")
			if tc.tenant == "sys" {
				require.Contains(t, records[0].Message, "down, offline")
			} else {
				require.NotContains(t, records[0].Message, "offline")
			}
		})
	}
}

func TestProcessListRejectsIncompleteSnapshots(t *testing.T) {
	proc := newProcessListProc(t.Context(), "sys")
	const show = query.ProcessListFormat_MySQLProcessList
	partial := []string{"healthy", "offline"}
	_, err := fetchSessions(proc, partial, show)
	require.Error(t, err, "cannot publish partial results without a warning sink")

	warnings := process.NewWarningProbe()
	proc.SetWarningDiagnosticBatch(warnings)
	_, err = fetchSessions(proc, partial, query.ProcessListFormat_LegacyProcessList)
	require.Error(t, err)
	for _, nodes := range [][]string{nil, {""}, {"offline"}, {"offline", "healthy", "denied"}, {"healthy", "malformed"}, {"healthy", "timeout"}} {
		rows, err := fetchSessions(proc, nodes, show)
		require.Error(t, err, "%v", nodes)
		require.Empty(t, rows)
	}
	ctx, cancel := context.WithCancel(proc.Ctx)
	cancel()
	proc.Ctx = ctx
	_, err = fetchSessions(proc, partial, show)
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, warnings.Warned())
}
