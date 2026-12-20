// Copyright 2021 Matrix Origin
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
	"encoding/binary"
	"errors"
	"fmt"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestQueryInterruptionPacket(t *testing.T) {
	ses := newSes(gomock.NewController(t))
	defer ses.Close()
	wire := &prepareResponseCaptureConn{}
	conn, err := NewIOSession(wire, getPu(""), "")
	require.NoError(t, err)
	mp := NewMysqlClientProtocol("", 42, conn, 1024, getPu("").SV)
	mp.SetSession(ses)
	mp.capability = CLIENT_PROTOCOL_41
	for _, cmd := range []CommandType{COM_QUERY, COM_STMT_EXECUTE} {
		for _, tc := range []struct {
			err   error
			code  uint16
			state string
		}{
			{context.Canceled, 1317, "70100"},
			{fmt.Errorf("remote: %w", errors.Join(context.Canceled, context.Canceled)), 1317, "70100"},
			{context.DeadlineExceeded, 1105, "HY000"},
			{errors.Join(context.Canceled, errors.New("write failed")), 1105, "HY000"},
			{errors.Join(context.Canceled, moerr.NewInvalidInput(context.Background(), "bad input")), moerr.ErrInvalidInput, moerr.MySQLDefaultSqlState},
		} {
			wire.writes = nil
			require.NoError(t, mp.SendResponse(context.Background(), NewGeneralErrorResponse(cmd, 0, tc.err)))
			packets := splitProtocolPackets(t, wire.writes)
			require.Len(t, packets, 1)
			require.Equal(t, tc.code, binary.LittleEndian.Uint16(packets[0][1:]))
			require.Equal(t, tc.state, string(packets[0][4:9]))
			if tc.code == 1317 {
				require.Contains(t, string(packets[0][9:]), "context canceled")
			}
		}
	}
}

func TestStandaloneSleep(t *testing.T) {
	for sql, want := range map[string]bool{
		"select (sleep(5))":                                    true,
		"select ((sleep((?))))":                                true,
		"select (sleep(5)+1)":                                  false,
		"SELECT SLEEP(5)":                                      true,
		"select SlEeP(0.1) as pause":                           true,
		"select sleep(?)":                                      true,
		"select sleep(@seconds)":                               true,
		"select sleep(cast(@seconds as unsigned))":             true,
		"select sleep(@seconds + 1)":                           true,
		"select sleep(@@lock_wait_timeout)":                    true,
		"select sleep(2 + 3)":                                  true,
		"select sleep((1 + 2) * 3)":                            true,
		"select sleep(? + 1)":                                  true,
		"select sleep(cast(+(6 div 2) as signed) / -(-2) % 2)": true,
		"select sleep(2 | 3)":                                  true,
		"select sleep((1 << 2) & 7 ^ 1 >> 0)":                  true,
		"select sleep(~0 >> 62)":                               true,
		"select sleep(2 | @seconds)":                           true,
		"select sleep(2 | ?)":                                  true,
		"select sleep(2 | sleep(1))":                           false,
		"select sleep(2 | 3) + 1":                              false,
		"select sleep(id) from t":                              false,
		"select sleep((select 1))":                             false,
		"select 1, sleep(2 + 3)":                               false,
		"select sleep(2 + sleep(1))":                           false,
		"select sleep(2 + 3) group by 1":                       false,
		"select sleep(2 + 3) having true":                      false,
		"select sleep(5),1":                                    false,
		"select sleep(5) from t":                               false,
		"select 1 from t where sleep(5)=0":                     false,
		"select sleep(5) where false":                          false,
		"select sleep(5)+1":                                    false,
		"select sleep(sleep(5))":                               false,
		"select sleep(5) union all select 1":                   false,
		"select sleep(5) limit 1":                              false,
	} {
		t.Run(sql, func(t *testing.T) {
			stmt, err := mysql.ParseOne(context.Background(), sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			require.Equal(t, want, isStandaloneSleep(stmt))
		})
	}
}

func TestStandaloneSleepKillScope(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rt := &Routine{cancelRequestFunc: cancel}
	info := &process.SessionInfo{}
	func() {
		defer rt.armSleep(info)()
		wake, end := info.BeginSleep()
		defer end()
		rt.killQuery(false, "")
		rt.killQuery(false, "")
		select {
		case <-wake:
		default:
			t.Fatal("KILL QUERY did not wake SLEEP")
		}
		require.NoError(t, ctx.Err())
	}()
	require.Nil(t, info.BeginSleep)
	rt.killQuery(false, "")
	require.ErrorIs(t, ctx.Err(), context.Canceled)
}
