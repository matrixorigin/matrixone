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
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestAppendRecoveryPolicyWindowsUsesSessionTimeZone(t *testing.T) {
	loc := time.FixedZone("UTC+8", 8*60*60)
	items := appendRecoveryPolicyWindows(nil,
		recoveryTableName{db: "db", table: "t"},
		recoveryTableIdentity{database: 1, physical: 2},
		time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC).UnixNano(),
		time.Date(2026, 12, 20, 12, 0, 1, 0, time.UTC).UnixNano(),
		[]recoveryPolicy{{
			tableRecoveryWindow: tableRecoveryWindow{level: "account"},
			start:               time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC).UnixNano(),
			end:                 time.Date(2026, 12, 20, 12, 0, 1, 0, time.UTC).UnixNano(),
		}},
		loc,
	)
	require.Len(t, items, 1)
	require.Equal(t, "2026-12-20 20:00:00", items[0].start)
	require.Equal(t, "2026-12-20 20:00:01", items[0].end)
}

func TestFormatRecoveryWindowTimestampDisambiguatesFallBack(t *testing.T) {
	loc, err := time.LoadLocation("America/New_York")
	require.NoError(t, err)

	first := time.Date(2026, 11, 1, 5, 30, 0, 0, time.UTC).UnixNano()
	second := time.Date(2026, 11, 1, 6, 30, 0, 0, time.UTC).UnixNano()
	require.Equal(t, "2026-11-01 01:30:00 -04:00", formatRecoveryWindowTimestamp(first, loc))
	require.Equal(t, "2026-11-01 01:30:00 -05:00", formatRecoveryWindowTimestamp(second, loc))

	parsedFirst, err := doResolveTimeStampInLocation(formatRecoveryWindowTimestamp(first, loc), loc)
	require.NoError(t, err)
	require.Equal(t, first, parsedFirst)
	parsedSecond, err := doResolveTimeStampInLocation(formatRecoveryWindowTimestamp(second, loc), loc)
	require.NoError(t, err)
	require.Equal(t, second, parsedSecond)
}

type recoveryWindowExecRecorder struct {
	backgroundExecTest
}

func (recorder *recoveryWindowExecRecorder) Exec(ctx context.Context, sql string) error {
	recorder.sql2result[sql] = newMrsForShowTables(nil)
	return recorder.backgroundExecTest.Exec(ctx, sql)
}

func TestSearchTablesReadsCatalogAtSnapshotTimestamp(t *testing.T) {
	ses := newValidateSession(t)
	ses.SetTenantInfo(&TenantInfo{Tenant: "tenant"})

	bh := &recoveryWindowExecRecorder{}
	bh.init()
	tableToSnaps, tableToPitrs, err := searchTables(
		context.Background(), ses, bh, tree.RECOVERYWINDOWLEVELDATABASE,
		"tenant", "db", "", nil,
		[]tableRecoveryWindowForSnapshot{{
			snapshotName: "snapshot",
			level:        tree.SNAPSHOTLEVELDATABASE.String(),
			ts:           42,
			databaseName: "db",
		}},
		1,
	)
	require.NoError(t, err)
	require.Empty(t, tableToSnaps)
	require.Empty(t, tableToPitrs)
	require.Len(t, bh.executedSQLs, 1)
	require.Contains(t, bh.executedSQLs[0], "`mo_catalog`.`mo_tables` {MO_TS = 42}")
	require.NotContains(t, bh.executedSQLs[0], "SNAPSHOT =")
}
