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

package v4_0_8_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/bootstrap/versions"
	"github.com/matrixorigin/matrixone/pkg/bootstrap/versions/v4_0_8"
	"github.com/matrixorigin/matrixone/pkg/bootstrap/versions/v4_0_9"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/frontend"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	mock_executor "github.com/matrixorigin/matrixone/pkg/util/executor/test"
	"github.com/matrixorigin/matrixone/pkg/util/sysview"
	"github.com/stretchr/testify/require"
)

func TestQueryPublicationClusterUpgradeColumns(t *testing.T) {
	testQueryPublicationClusterUpgradeColumns(t, v4_0_8.Handler.HandleClusterUpgrade, false)
}

func TestV409ReconcilesQueryPublicationAndMetricCatalog(t *testing.T) {
	testQueryPublicationClusterUpgradeColumns(t, v4_0_9.Handler.HandleClusterUpgrade, true)
}

func TestV409ReconcilesIcebergPublishAdmissionToken(t *testing.T) {
	const tenantID uint32 = 42
	const addToken = "alter table mo_catalog.mo_iceberg_publish_jobs add column admission_token varchar(36)"
	const tokenProbe = "att_database = 'mo_catalog' and att_relname = 'mo_iceberg_publish_jobs' and attname = 'admission_token';"
	views := map[string]string{
		"COLUMNS": sysview.InformationSchemaColumnsDDL,
		"TABLES":  sysview.InformationSchemaTablesCurrentDDL,
	}
	for _, view := range sysview.PropertyGraphViews {
		views[view.Name] = view.DDL
	}
	readErr := errors.New("admission token probe failed")
	alterErr := errors.New("admission token alter failed")
	for _, test := range []struct {
		name       string
		present    bool
		probeErr   error
		ddlErr     error
		wantAlters int
	}{
		{name: "missing column is added once", wantAlters: 1},
		{name: "existing column is preserved", present: true},
		{name: "probe failure propagates", probeErr: readErr},
		{name: "alter failure propagates", ddlErr: alterErr, wantAlters: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			pool := mpool.MustNewZeroNoFixed()
			t.Cleanup(func() {
				require.Zero(t, pool.CurrNB())
				mpool.DeleteMPool(pool)
			})
			ctrl := gomock.NewController(t)
			txnOp := mock_frontend.NewMockTxnOperator(ctrl)
			txnOp.EXPECT().TxnOptions().Return(txn.TxnOptions{}).AnyTimes()
			tx := mock_executor.NewMockTxnExecutor(ctrl)
			tx.EXPECT().Txn().Return(txnOp).AnyTimes()
			present, probes, alters := test.present, 0, 0
			tx.EXPECT().Exec(gomock.Any(), gomock.Any()).DoAndReturn(func(sql string, opts executor.StatementOption) (executor.Result, error) {
				require.Equal(t, tenantID, opts.AccountID())
				switch {
				case strings.Contains(sql, "FROM mo_catalog.mo_columns") && strings.HasSuffix(sql, tokenProbe):
					probes++
					if present {
						return catalogUpgradeColumnResult(t, pool, "VARCHAR", "YES", ""), nil
					}
					return executor.Result{}, test.probeErr
				case sql == addToken:
					require.Equal(t, versions.UpgradeStatementOption(tenantID), opts)
					require.False(t, present)
					alters++
					present = test.ddlErr == nil
					return executor.Result{}, test.ddlErr
				case strings.Contains(sql, "`VIEW_DEFINITION`") && strings.Contains(sql, "tbl.reldatabase = 'information_schema'"):
					for name, ddl := range views {
						if strings.HasSuffix(sql, "tbl.relname = '"+name+"'") {
							result := executor.NewMemResult([]types.Type{types.T_varchar.ToType()}, pool)
							result.NewBatchWithRowCount(1)
							require.NoError(t, executor.AppendStringRows(result, 0, []string{ddl}))
							return result.GetResult(), nil
						}
					}
				}
				t.Fatalf("unexpected SQL: %s", sql)
				return executor.Result{}, nil
			}).AnyTimes()

			err := v4_0_9.Handler.HandleTenantUpgrade(t.Context(), int32(tenantID), tx)
			if test.probeErr != nil {
				require.ErrorIs(t, err, test.probeErr)
			} else {
				require.ErrorIs(t, err, test.ddlErr)
			}
			require.Equal(t, 1, probes)
			if err == nil {
				require.True(t, present)
				require.NoError(t, v4_0_9.Handler.HandleTenantUpgrade(t.Context(), int32(tenantID), tx))
				require.Equal(t, 2, probes)
			}
			require.Equal(t, test.wantAlters, alters)
		})
	}
}

func testQueryPublicationClusterUpgradeColumns(
	t *testing.T, upgrade func(context.Context, executor.TxnExecutor) error, reconcileBranchOrigin bool,
) {
	t.Helper()
	const addScope = "alter table mo_catalog.mo_pubs add column scope_kind tinyint unsigned not null default 0"
	const addDefinition = "alter table mo_catalog.mo_pubs add column query_definition mediumtext default null"
	const widenDefinition = "alter table mo_catalog.mo_pubs modify column query_definition mediumtext default null"
	const createReceipt = "CREATE TABLE IF NOT EXISTS system_metrics.metric_batch_receipt" +
		" (batch_id varchar(36) primary key, created_at datetime(6) not null default current_timestamp(6))"
	const createProgress = "CREATE TABLE IF NOT EXISTS system_metrics.metric_file_progress" +
		" (publisher_id varchar(36) not null, first_seq bigint not null, last_seq bigint not null," +
		" revision tinyint not null default 0, primary key (publisher_id, first_seq))"
	const receiptRow = "saved batch receipt"
	const progressRow = "saved file progress"
	createBranchOrigin := frontend.MoCatalogBranchRestoreOriginDDL
	type column struct {
		dataType, nullable, defaultValue string
	}
	scope := column{"TINYINT UNSIGNED", "NO", "0"}
	text := column{"TEXT", "YES", "NULL"}
	mediumText := column{"MEDIUMTEXT", "YES", ""}
	readErr := errors.New("catalog read failure")
	ddlErr := errors.New("catalog DDL failure")
	type upgradeCase struct {
		name       string
		scope      column
		def        column
		receipt    string
		progress   string
		changes    []string
		wrongCol   string
		readErr    error
		ddlFails   string
		hasOrigin  bool
		originRead error
		originDDL  error
	}
	cases := []upgradeCase{
		{name: "main 4.0.7/53", changes: []string{addScope, addDefinition}},
		{name: "QUERY preview 4.0.7/55", scope: scope, def: text, changes: []string{widenDefinition}},
		{name: "main 4.0.7/55", receipt: receiptRow, progress: progressRow, changes: []string{addScope, addDefinition}},
		{name: "main 4.0.7/65", receipt: receiptRow, progress: progressRow, changes: []string{addScope, addDefinition}},
		{name: "main 4.0.7/66", receipt: receiptRow, progress: progressRow, changes: []string{addScope, addDefinition}, hasOrigin: true},
		{name: "QUERY 4.0.8/1", scope: scope, def: mediumText},
		{name: "QUERY 4.0.8/2", scope: scope, def: mediumText, receipt: receiptRow, progress: progressRow},
		{name: "receipt table already installed", scope: scope, def: mediumText, receipt: receiptRow},
		{name: "progress table already installed", scope: scope, def: mediumText, progress: progressRow},
		{name: "scope column already installed", scope: scope, changes: []string{addDefinition}},
		{name: "missing scope with definition present", def: mediumText, changes: []string{addScope}},
		{name: "invalid scope type", scope: column{"INT", "NO", "0"}, wrongCol: "scope_kind"},
		{name: "invalid scope nullability", scope: column{"TINYINT UNSIGNED", "YES", "0"}, wrongCol: "scope_kind"},
		{name: "invalid scope default", scope: column{"TINYINT UNSIGNED", "NO", "1"}, wrongCol: "scope_kind"},
		{name: "invalid definition type", def: column{"VARCHAR", "YES", "NULL"}, wrongCol: "query_definition"},
		{name: "invalid definition nullability", def: column{"MEDIUMTEXT", "NO", "NULL"}, wrongCol: "query_definition"},
		{name: "invalid definition default", def: column{"TEXT", "YES", "1"}, wrongCol: "query_definition"},
		{name: "scope read fails", wrongCol: "scope_kind", readErr: readErr},
		{name: "definition read fails", wrongCol: "query_definition", readErr: readErr},
		{name: "scope DDL fails", ddlFails: addScope},
		{name: "definition DDL fails", scope: scope, def: text, ddlFails: widenDefinition},
		{name: "receipt DDL fails", scope: scope, def: mediumText, ddlFails: createReceipt},
		{name: "progress DDL fails", scope: scope, def: mediumText, ddlFails: createProgress},
	}
	if reconcileBranchOrigin {
		cases = append(cases,
			upgradeCase{name: "branch origin check fails", scope: scope, def: mediumText, originRead: readErr},
			upgradeCase{name: "branch origin DDL fails", scope: scope, def: mediumText, originDDL: ddlErr},
		)
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			pool := mpool.MustNewZeroNoFixed()
			t.Cleanup(func() {
				require.Zero(t, pool.CurrNB())
				mpool.DeleteMPool(pool)
			})
			current := map[string]column{"scope_kind": test.scope, "query_definition": test.def}
			metricTables := make(map[string]string)
			if test.receipt != "" {
				metricTables[createReceipt] = test.receipt
			}
			if test.progress != "" {
				metricTables[createProgress] = test.progress
			}
			failDDL := test.ddlFails
			var metricAttempts []string
			var changes []string
			hasOrigin := test.hasOrigin
			originReads, originCreates := 0, 0
			txnOperator := mock_frontend.NewMockTxnOperator(gomock.NewController(t))
			txnOperator.EXPECT().TxnOptions().Return(txn.TxnOptions{}).AnyTimes()
			tx := executor.NewMemTxnExecutor(func(sql string) (executor.Result, error) {
				if strings.Contains(sql, "FROM mo_catalog.mo_columns") {
					require.Contains(t, sql, "AND account_id = 0")
					for name, value := range current {
						if strings.HasSuffix(sql, "att_database = 'mo_catalog' and att_relname = 'mo_pubs' and attname = '"+name+"';") {
							if name == test.wrongCol && test.readErr != nil {
								return executor.Result{}, test.readErr
							}
							if value.dataType == "" {
								return executor.Result{}, nil
							}
							return catalogUpgradeColumnResult(t, pool, value.dataType, value.nullable, value.defaultValue), nil
						}
					}
				}
				if sql == createReceipt || sql == createProgress {
					metricAttempts = append(metricAttempts, sql)
					if sql == failDDL {
						return executor.Result{}, ddlErr
					}
					if _, exists := metricTables[sql]; !exists {
						metricTables[sql] = ""
					}
					// A nonempty result also lets the pool check prove that
					// each successful metric DDL releases its result.
					result := executor.NewMemResult([]types.Type{types.T_int8.ToType()}, pool)
					result.NewBatchWithRowCount(1)
					require.NoError(t, executor.AppendFixedRows(result, 0, []int8{1}))
					return result.GetResult(), nil
				}
				if strings.HasPrefix(sql, "SELECT reldatabase, relname, account_id FROM mo_catalog.mo_tables") &&
					strings.HasSuffix(sql, "reldatabase = 'mo_catalog' AND relname = '"+catalog.MO_BRANCH_ORIGIN+"'") {
					require.True(t, reconcileBranchOrigin)
					require.Contains(t, sql, "account_id = 0")
					require.Equal(t, []string{createReceipt, createProgress}, metricAttempts)
					originReads++
					if test.originRead != nil || !hasOrigin {
						return executor.Result{}, test.originRead
					}
					result := executor.NewMemResult([]types.Type{types.T_varchar.ToType()}, pool)
					result.NewBatchWithRowCount(1)
					require.NoError(t, executor.AppendStringRows(result, 0, []string{catalog.MO_BRANCH_ORIGIN}))
					return result.GetResult(), nil
				}
				if sql == createBranchOrigin {
					require.True(t, reconcileBranchOrigin)
					require.False(t, hasOrigin, "do not recreate an existing branch origin table")
					originCreates++
					if test.originDDL != nil {
						return executor.Result{}, test.originDDL
					}
					hasOrigin = true
					return executor.Result{}, nil
				}
				if sql == failDDL {
					return executor.Result{}, ddlErr
				}
				switch sql {
				case addScope:
					current["scope_kind"] = scope
				case addDefinition, widenDefinition:
					current["query_definition"] = mediumText
				default:
					t.Fatalf("unexpected SQL: %s", sql)
				}
				changes = append(changes, sql)
				return executor.Result{}, nil
			}, txnOperator)
			err := upgrade(t.Context(), tx)
			if test.ddlFails != "" {
				require.ErrorIs(t, err, ddlErr)
				require.Empty(t, changes)
				require.Zero(t, originReads)
				require.Zero(t, originCreates)
				switch test.ddlFails {
				case createReceipt:
					require.Equal(t, []string{createReceipt}, metricAttempts)
					require.Empty(t, metricTables)
				case createProgress:
					require.Equal(t, []string{createReceipt, createProgress}, metricAttempts)
					require.Equal(t, map[string]string{createReceipt: ""}, metricTables)
				default:
					require.Empty(t, metricAttempts)
					return
				}
				failDDL = ""
				metricAttempts = nil
				err = upgrade(t.Context(), tx)
			}
			if test.wrongCol != "" {
				if test.readErr != nil {
					require.ErrorIs(t, err, test.readErr)
				} else {
					require.ErrorContains(t, err, "incompatible mo_pubs column "+test.wrongCol)
				}
				require.Empty(t, changes)
				require.Empty(t, metricAttempts)
				require.Zero(t, originReads)
				return
			}
			if test.originRead != nil {
				require.ErrorIs(t, err, test.originRead)
				require.Equal(t, 1, originReads)
				require.Zero(t, originCreates)
				return
			}
			if test.originDDL != nil {
				require.ErrorIs(t, err, test.originDDL)
				require.Equal(t, 1, originReads)
				require.Equal(t, 1, originCreates)
				require.False(t, hasOrigin)
				return
			}
			require.NoError(t, err)
			require.Equal(t, test.changes, changes)
			require.Equal(t, []string{createReceipt, createProgress}, metricAttempts)
			wantMetrics := map[string]string{createReceipt: test.receipt, createProgress: test.progress}
			require.Equal(t, wantMetrics, metricTables)
			if reconcileBranchOrigin {
				require.True(t, hasOrigin)
				require.Equal(t, 1, originReads)
				if test.hasOrigin {
					require.Zero(t, originCreates)
				} else {
					require.Equal(t, 1, originCreates)
				}
			}
			changes = nil
			metricAttempts = nil
			originCreates = 0
			require.NoError(t, upgrade(t.Context(), tx))
			require.Empty(t, changes)
			require.Equal(t, []string{createReceipt, createProgress}, metricAttempts)
			require.Equal(t, wantMetrics, metricTables)
			require.Zero(t, originCreates)
		})
	}
}

func catalogUpgradeColumnResult(t *testing.T, pool *mpool.MPool, dataType, nullable, defaultValue string) executor.Result {
	t.Helper()
	text := types.T_varchar.ToType()
	number := types.T_int64.ToType()
	result := executor.NewMemResult([]types.Type{
		text, text, number, number, number, number, types.T_int32.ToType(), text, text, text,
	}, pool)
	result.NewBatchWithRowCount(1)
	require.NoError(t, executor.AppendStringRows(result, 0, []string{dataType}))
	require.NoError(t, executor.AppendStringRows(result, 1, []string{nullable}))
	for i := 2; i <= 5; i++ {
		require.NoError(t, executor.AppendFixedRows(result, i, []int64{0}))
	}
	require.NoError(t, executor.AppendFixedRows(result, 6, []int32{1}))
	require.NoError(t, executor.AppendStringRows(result, 7, []string{defaultValue}))
	require.NoError(t, executor.AppendStringRows(result, 8, []string{""}))
	require.NoError(t, executor.AppendStringRows(result, 9, []string{""}))
	return result.GetResult()
}
