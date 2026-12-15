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

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func registerEmptyHistoricalCDCTasks(bh *backgroundExecTest, ts int64, account uint32) string {
	query := fmt.Sprintf("select '1' from mo_catalog.mo_cdc_task {MO_TS = %d} limit 1", ts)
	if account != 0 {
		query = fmt.Sprintf("select '1' from mo_catalog.mo_cdc_task {MO_TS = %d} where account_id = %d limit 1", ts, account)
	}
	bh.sql2result[query] = newMrsForRestoreStringRows([]string{"1"}, nil)
	return query
}

func TestHistoricalCDCAccountRestorePreflight(t *testing.T) {
	const schemaQuery = "select attname from mo_catalog.mo_columns {MO_TS = 123} where account_id = 0 and att_database = 'mo_catalog' and att_relname = 'mo_cdc_watermark' and attname in ('source_table_id','owner_generation','pending_source_table_id','target_identity')"
	const systemTaskQuery = "select '1' from mo_catalog.mo_cdc_task {MO_TS = 123} limit 1"
	columns := []string{"source_table_id", "owner_generation", "pending_source_table_id", "target_identity"}
	for _, tc := range []struct {
		name          string
		account       uint32
		missing       string
		schemaFails   bool
		taskFails     bool
		hasTask       bool
		noTaskCatalog bool
		want          string
	}{
		{name: "system without tasks", account: 0},
		{name: "system with task", account: 0, hasTask: true, want: "CDC tasks at the restore point"},
		{name: "old schema", account: 0, missing: "pending_source_table_id", want: "incompatible schema"},
		{name: "schema read failure", account: 0, schemaFails: true, want: "metadata read failed"},
		{name: "task read failure", account: 0, taskFails: true, want: "task read failed"},
		{name: "tenant without tasks", account: 42},
		{name: "tenant with task", account: 42, hasTask: true, want: "CDC tasks at the restore point"},
		{name: "tenant predates CDC catalog", account: 42, noTaskCatalog: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bh := &backgroundExecTest{}
			bh.init()
			var rows [][]interface{}
			for _, col := range columns {
				if col != tc.missing {
					rows = append(rows, []interface{}{col})
				}
			}
			bh.sql2result[schemaQuery] = newMrsForRestoreStringRows([]string{"attname"}, rows)
			taskQuery := systemTaskQuery
			if tc.account != 0 {
				// A different tenant's task must not block this tenant's restore.
				bh.sql2result[systemTaskQuery] = newMrsForRestoreStringRows([]string{"1"}, [][]interface{}{{"1"}})
				taskQuery = fmt.Sprintf("select '1' from mo_catalog.mo_cdc_task {MO_TS = 123} where account_id = %d limit 1", tc.account)
			}
			if tc.hasTask {
				bh.sql2result[taskQuery] = newMrsForRestoreStringRows([]string{"1"}, [][]interface{}{{"1"}})
			} else {
				bh.sql2result[taskQuery] = newMrsForRestoreStringRows([]string{"1"}, nil)
			}
			if tc.schemaFails {
				bh.sql2err[schemaQuery] = moerr.NewInternalErrorNoCtx("metadata read failed")
			}
			if tc.taskFails {
				bh.sql2err[taskQuery] = moerr.NewInternalErrorNoCtx("task read failed")
			}
			if tc.noTaskCatalog {
				bh.sql2err[taskQuery] = moerr.NewNoSuchTableNoCtx("mo_catalog", "mo_cdc_task")
			}
			err := preflightHistoricalCDCAccountRestore(context.Background(), bh, 123, tc.account)
			if tc.want == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.want)
			}
			if tc.account != 0 {
				require.Equal(t, []string{taskQuery}, bh.executedSQLs)
				require.Equal(t, []uint32{0}, bh.executionAccountIDs)
			}
		})
	}
}

func TestClusterRestoreRejectsLegacyCDCBeforeAccountSideEffects(t *testing.T) {
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	defer ses.Close()
	bh := &backgroundExecTest{}
	bh.init()
	const ts = int64(123)
	current := getCurrentExistsAccountsFmt
	past := fmt.Sprintf(getPastAccountsFmt, ts)
	legacyColumns := "select attname from mo_catalog.mo_columns {MO_TS = 123} where account_id = 0 and att_database = 'mo_catalog' and att_relname = 'mo_cdc_watermark' and attname in ('source_table_id','owner_generation','pending_source_table_id','target_identity')"
	bh.sql2result[current] = newMrsForRestoreStringRows([]string{"account_id", "account_name"}, [][]interface{}{{"0", "sys"}, {"42", "must_not_be_dropped"}})
	bh.sql2result[past] = newMrsForRestoreStringRows([]string{"account_id", "account_name", "admin_name", "comments"}, [][]interface{}{{"0", "sys", "root", ""}})
	bh.sql2result[legacyColumns] = newMrsForRestoreStringRows([]string{"attname"}, nil)
	var retired []uint32
	err := restoreToCluster(defines.AttachAccountId(context.Background(), 0), ses, bh, "old", ts, &retired)
	require.ErrorContains(t, err, "incompatible schema")
	require.Empty(t, retired)
	require.Equal(t, []string{current, past, legacyColumns}, bh.executedSQLs)
}

func TestPitrRestoreRejectsLegacyCDCBeforeSideEffects(t *testing.T) {
	bh := &backgroundExecTest{}
	bh.init()
	const query = "select attname from mo_catalog.mo_columns {MO_TS = 123} where account_id = 0 and att_database = 'mo_catalog' and att_relname = 'mo_cdc_watermark' and attname in ('source_table_id','owner_generation','pending_source_table_id','target_identity')"
	bh.sql2result[query] = newMrsForRestoreStringRows([]string{"attname"}, nil)
	err := preflightRestorePitrEntry(context.Background(), "", bh, "old", 123, tree.RESTORELEVELACCOUNT, "", 0)
	require.ErrorContains(t, err, "incompatible schema")
	require.Equal(t, []string{query}, bh.executedSQLs)
}

func TestSnapshotRestoreRejectsCDCBeforeSideEffects(t *testing.T) {
	bh := &backgroundExecTest{}
	bh.init()
	const targetQuery = "select cast(account_id as varchar(20)) from mo_catalog.mo_account where account_name = 'dst'"
	const taskQuery = "select '1' from mo_catalog.mo_cdc_task {MO_TS = 123} where account_id = 42 limit 1"
	bh.sql2result[targetQuery] = newMrsForRestoreStringRows([]string{"account_id"}, [][]interface{}{{"43"}})
	bh.sql2result[taskQuery] = newMrsForRestoreStringRows([]string{"1"}, [][]interface{}{{"1"}})
	stmt := &tree.RestoreSnapShot{
		Level:         tree.RESTORELEVELACCOUNT,
		AccountName:   "src",
		ToAccountName: "dst",
	}
	snapshot := snapshotRecord{ts: 123, level: tree.RESTORELEVELACCOUNT.String(), objId: 42}
	err := preflightRestoreSnapshotEntry(context.Background(), nil, bh, stmt, snapshot)
	require.ErrorContains(t, err, "CDC tasks at the restore point")
	require.Equal(t, []string{targetQuery, taskQuery}, bh.executedSQLs)
	require.Equal(t, []uint32{0, 0}, bh.executionAccountIDs)
}

func TestPitrRestoreRejectsCDCBeforeSideEffects(t *testing.T) {
	bh := &backgroundExecTest{}
	bh.init()
	const taskQuery = "select '1' from mo_catalog.mo_cdc_task {MO_TS = 123} where account_id = 42 limit 1"
	bh.sql2result[taskQuery] = newMrsForRestoreStringRows([]string{"1"}, [][]interface{}{{"1"}})
	err := preflightRestorePitrEntry(context.Background(), "", bh, "old", 123, tree.RESTORELEVELACCOUNT, "", 42)
	require.ErrorContains(t, err, "CDC tasks at the restore point")
	require.Equal(t, []string{taskQuery}, bh.executedSQLs)
	require.Equal(t, []uint32{0}, bh.executionAccountIDs)
}
