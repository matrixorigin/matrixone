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
	"regexp"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func TestFormatComStatistics(t *testing.T) {
	require.Equal(t,
		"Uptime: 4  Threads: 2  Questions: 10  Slow queries: 0  Opens: 0  Flush tables: 0  Open tables: 0  Queries per second avg: 2.500",
		formatComStatistics(4*time.Second+300*time.Millisecond, 2, 10))
	// A sub-second uptime must not divide by zero.
	require.Contains(t, formatComStatistics(0, 1, 3), "Uptime: 1  Threads: 1  Questions: 3")

	// mysqlnd's own parser (and mysqladmin) read these numeric fields.
	re := regexp.MustCompile(`^Uptime: \d+  Threads: \d+  Questions: \d+  Slow queries: \d+  Opens: \d+  Flush tables: \d+  Open tables: \d+  Queries per second avg: \d+\.\d{3}$`)
	require.Regexp(t, re, comStatisticsText(nil))
}

func TestSendStatisticsResponse(t *testing.T) {
	sv, err := getSystemVariables("test/system_vars_config.toml")
	require.NoError(t, err)
	pu := config.NewParameterUnit(sv, nil, nil, nil)
	pu.SV.SkipCheckUser = true
	setSessionAlloc("", NewLeakCheckAllocator())
	setPu("", pu)
	rawConn := &testConn{}
	ioses, err := NewIOSession(rawConn, pu, "")
	require.NoError(t, err)
	mp := &MysqlProtocolImpl{}
	mp.io = NewIOPackage(true)
	mp.tcpConn = ioses
	mp.capability = CLIENT_PROTOCOL_41

	text := formatComStatistics(10*time.Second, 3, 7)
	resp := NewResponse(StatisticsResponse, 0, 0, 0, 0, int(COM_STATISTICS), text)
	require.NoError(t, mp.SendResponse(context.TODO(), resp))

	// COM_STATISTICS is answered by exactly one packet whose payload is the
	// statistics text itself: no OK (0x00), ERR (0xff) or EOF header byte.
	packets := splitProtocolPackets(t, rawConn.data)
	require.Len(t, packets, 1)
	require.Equal(t, text, string(packets[0]))
}

// IDENTIFIED WITH <plugin> BY accepts MySQL's password plugins and rejects
// other plugin names instead of ignoring them (#34278).
func TestCheckAccountAuthPlugin(t *testing.T) {
	ctx := context.TODO()
	require.NoError(t, checkAccountAuthPlugin(ctx, nil))
	require.NoError(t, checkAccountAuthPlugin(ctx, &tree.AccountIdentified{Typ: tree.AccountIdentifiedByPassword}))
	for _, plugin := range []string{"caching_sha2_password", "mysql_native_password", "sha256_password", "Caching_SHA2_Password"} {
		require.NoError(t, checkAccountAuthPlugin(ctx, &tree.AccountIdentified{Typ: tree.AccountIdentifiedByPassword, AuthPlugin: plugin}), plugin)
	}
	err := checkAccountAuthPlugin(ctx, &tree.AccountIdentified{Typ: tree.AccountIdentifiedByPassword, AuthPlugin: "auth_socket"})
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported))
	require.Contains(t, err.Error(), "auth_socket")
}
