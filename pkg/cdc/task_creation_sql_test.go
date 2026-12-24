// Copyright 2024 Matrix Origin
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

package cdc

import (
	"context"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/require"
)

func TestValidateTaskSourceEligibilityUsesActiveObjectIdentity(t *testing.T) {
	ctx := context.Background()

	makeTableResult := func(dbID, tableID uint64, dbName, tableName string) executor.Result {
		res := executor.NewMemResult([]types.Type{
			types.T_uint64.ToType(),
			types.T_varchar.ToType(),
			types.T_uint64.ToType(),
			types.T_varchar.ToType(),
			types.T_varchar.ToType(),
			types.T_uint32.ToType(),
			types.T_blob.ToType(),
			types.T_bool.ToType(),
			types.T_varchar.ToType(),
		}, mpool.MustNewZero())
		res.NewBatchWithRowCount(1)
		require.NoError(t, executor.AppendFixedRows(res, 0, []uint64{tableID}))
		require.NoError(t, executor.AppendStringRows(res, 1, []string{tableName}))
		require.NoError(t, executor.AppendFixedRows(res, 2, []uint64{dbID}))
		require.NoError(t, executor.AppendStringRows(res, 3, []string{dbName}))
		require.NoError(t, executor.AppendStringRows(res, 4, []string{""}))
		require.NoError(t, executor.AppendFixedRows(res, 5, []uint32{7}))
		require.NoError(t, executor.AppendBytesRows(res, 6, [][]byte{nil}))
		require.NoError(t, executor.AppendFixedRows(res, 7, []bool{true}))
		require.NoError(t, executor.AppendBytesRows(res, 8, [][]byte{nil}))
		return res.GetResult()
	}

	makeDBResult := func(dbID uint64, dbName string) executor.Result {
		res := executor.NewMemResult([]types.Type{
			types.T_uint64.ToType(),
			types.T_varchar.ToType(),
		}, mpool.MustNewZero())
		res.NewBatchWithRowCount(1)
		require.NoError(t, executor.AppendFixedRows(res, 0, []uint64{dbID}))
		require.NoError(t, executor.AppendStringRows(res, 1, []string{dbName}))
		return res.GetResult()
	}

	makePitrResult := func(hours uint8) executor.Result {
		res := executor.NewMemResult([]types.Type{
			types.T_uint8.ToType(),
			types.T_varchar.ToType(),
		}, mpool.MustNewZero())
		res.NewBatchWithRowCount(1)
		require.NoError(t, executor.AppendFixedRows(res, 0, []uint8{hours}))
		require.NoError(t, executor.AppendStringRows(res, 1, []string{"h"}))
		return res.GetResult()
	}

	tablePtsJSON, err := JsonEncode(&PatternTuples{
		Pts: []*PatternTuple{{
			Source: PatternTable{Database: "src_db", Table: "t1"},
			Sink:   PatternTable{Database: "dst_db", Table: "t1"},
		}},
	})
	require.NoError(t, err)

	dbPtsJSON, err := JsonEncode(&PatternTuples{
		Pts: []*PatternTuple{{
			Source: PatternTable{Database: "src_db", Table: CDCPitrGranularity_All},
			Sink:   PatternTable{Database: "dst_db", Table: CDCPitrGranularity_All},
		}},
	})
	require.NoError(t, err)

	t.Run("rejects stale table generation when only old obj_id had pitr", func(t *testing.T) {
		var pitrQueries []string
		tx := executor.NewMemTxnExecutor(func(sql string) (executor.Result, error) {
			if strings.Contains(sql, "FROM `mo_catalog`.`mo_tables`") {
				return makeTableResult(200, 302, "src_db", "t1"), nil
			}
			if strings.Contains(sql, "FROM mo_catalog.mo_pitr") {
				pitrQueries = append(pitrQueries, sql)
				// Only stale generation obj_id=301 would have existed; active obj_id=302 has none.
				return executor.Result{}, nil
			}
			t.Fatalf("unexpected sql: %s", sql)
			return executor.Result{}, nil
		}, nil)

		err := ValidateTaskSourceEligibility(ctx, tx, 7, tablePtsJSON, "", "")
		require.ErrorContains(t, err, "PITR config")
		require.Len(t, pitrQueries, 4)
		require.Contains(t, pitrQueries[0], "level = 'cluster' AND pitr_status = 1")
		require.Contains(t, pitrQueries[1], "level = 'account' AND account_id = 7 AND obj_id = 7 AND pitr_status = 1")
		require.Contains(t, pitrQueries[2], "level = 'database' AND account_id = 7 AND obj_id = 200 AND pitr_status = 1")
		require.Contains(t, pitrQueries[3], "level = 'table' AND account_id = 7 AND obj_id = 302 AND pitr_status = 1")
	})

	t.Run("accepts active table pitr matching current obj_id", func(t *testing.T) {
		tx := executor.NewMemTxnExecutor(func(sql string) (executor.Result, error) {
			if strings.Contains(sql, "FROM `mo_catalog`.`mo_tables`") {
				return makeTableResult(200, 302, "src_db", "t1"), nil
			}
			if strings.Contains(sql, "level = 'table'") &&
				strings.Contains(sql, "obj_id = 302") &&
				strings.Contains(sql, "pitr_status = 1") {
				return makePitrResult(3), nil
			}
			return executor.Result{}, nil
		}, nil)

		require.NoError(t, ValidateTaskSourceEligibility(ctx, tx, 7, tablePtsJSON, "", ""))
	})

	t.Run("rejects stale database generation on database wildcard scope", func(t *testing.T) {
		var sawLiveDBLookup, sawNewObjPitr bool
		tx := executor.NewMemTxnExecutor(func(sql string) (executor.Result, error) {
			if strings.Contains(sql, "FROM `mo_catalog`.`mo_tables`") {
				return makeTableResult(201, 401, "src_db", "t1"), nil
			}
			if strings.Contains(sql, "FROM mo_catalog.mo_database") {
				sawLiveDBLookup = true
				return makeDBResult(201, "src_db"), nil
			}
			if strings.Contains(sql, "level = 'database'") &&
				strings.Contains(sql, "obj_id = 201") &&
				strings.Contains(sql, "pitr_status = 1") {
				sawNewObjPitr = true
				return executor.Result{}, nil
			}
			return executor.Result{}, nil
		}, nil)

		err := ValidateTaskSourceEligibility(ctx, tx, 7, dbPtsJSON, "", "")
		require.ErrorContains(t, err, "PITR config")
		require.True(t, sawLiveDBLookup)
		require.True(t, sawNewObjPitr)
	})

	t.Run("preserves active account and cluster pitr coverage", func(t *testing.T) {
		accountPts, err := CDCParsePitrGranularity(ctx, CDCPitrGranularity_Account, "")
		require.NoError(t, err)
		accountPtsJSON, err := JsonEncode(accountPts)
		require.NoError(t, err)

		accountTx := executor.NewMemTxnExecutor(func(sql string) (executor.Result, error) {
			if strings.Contains(sql, "FROM `mo_catalog`.`mo_tables`") {
				return makeTableResult(201, 401, "src_db", "t1"), nil
			}
			if strings.Contains(sql, "level = 'account'") &&
				strings.Contains(sql, "account_id = 7") &&
				strings.Contains(sql, "obj_id = 7") &&
				strings.Contains(sql, "pitr_status = 1") {
				return makePitrResult(2), nil
			}
			return executor.Result{}, nil
		}, nil)
		require.NoError(t, ValidateTaskSourceEligibility(ctx, accountTx, 7, accountPtsJSON, "", ""))

		clusterTx := executor.NewMemTxnExecutor(func(sql string) (executor.Result, error) {
			if strings.Contains(sql, "FROM `mo_catalog`.`mo_tables`") {
				return makeTableResult(201, 401, "src_db", "t1"), nil
			}
			if strings.Contains(sql, "level = 'cluster'") &&
				strings.Contains(sql, "pitr_status = 1") {
				return makePitrResult(2), nil
			}
			return executor.Result{}, nil
		}, nil)
		require.NoError(t, ValidateTaskSourceEligibility(ctx, clusterTx, 7, accountPtsJSON, "", ""))
	})

	t.Run("uses unfiltered database scan for mode-2 malformed utf8 name", func(t *testing.T) {
		malformedDB := string([]byte{'d', 0xe9, 'A'})
		matchedDB := string([]byte{'d', 0xe9, 'a'})
		malformedPtsJSON, err := JsonEncode(&PatternTuples{
			SourceCaseMode: 2,
			Pts: []*PatternTuple{{
				Source: PatternTable{Database: malformedDB, Table: CDCPitrGranularity_All},
				Sink:   PatternTable{Database: "dst_db", Table: CDCPitrGranularity_All},
			}},
		})
		require.NoError(t, err)

		var sawUnfilteredDBQuery bool
		tx := executor.NewMemTxnExecutor(func(sql string) (executor.Result, error) {
			if strings.Contains(sql, "FROM `mo_catalog`.`mo_tables`") {
				return makeTableResult(505, 606, matchedDB, "t1"), nil
			}
			if strings.Contains(sql, "FROM mo_catalog.mo_database") {
				require.NotContains(t, sql, "lower(datname)")
				sawUnfilteredDBQuery = true
				return makeDBResult(505, matchedDB), nil
			}
			if strings.Contains(sql, "level = 'database'") &&
				strings.Contains(sql, "obj_id = 505") &&
				strings.Contains(sql, "pitr_status = 1") {
				return makePitrResult(2), nil
			}
			return executor.Result{}, nil
		}, nil)

		require.NoError(t, ValidateTaskSourceEligibility(ctx, tx, 7, malformedPtsJSON, "", ""))
		require.True(t, sawUnfilteredDBQuery)
	})
}

func TestValidateTaskSourceEligibilityRejectsSchemaEvolvedTables(t *testing.T) {
	ctx := context.Background()
	evolvedExtra := api.MustMarshalTblExtra(&api.SchemaExtra{FeatureFlag: features.SchemaEvolved})
	plainExtra := api.MustMarshalTblExtra(&api.SchemaExtra{})

	type tableRow struct {
		dbID      uint64
		tableID   uint64
		dbName    string
		tableName string
		hasFK     bool
		hasPK     bool
		extra     []byte
	}
	makeTableRows := func(rows ...tableRow) executor.Result {
		res := executor.NewMemResult([]types.Type{
			types.T_uint64.ToType(),
			types.T_varchar.ToType(),
			types.T_uint64.ToType(),
			types.T_varchar.ToType(),
			types.T_varchar.ToType(),
			types.T_uint32.ToType(),
			types.T_blob.ToType(),
			types.T_bool.ToType(),
			types.T_varchar.ToType(),
		}, mpool.MustNewZero())
		res.NewBatchWithRowCount(len(rows))
		tableIDs := make([]uint64, len(rows))
		tableNames := make([]string, len(rows))
		dbIDs := make([]uint64, len(rows))
		dbNames := make([]string, len(rows))
		createSQLs := make([]string, len(rows))
		accIDs := make([]uint32, len(rows))
		constraints := make([][]byte, len(rows))
		hasPKs := make([]bool, len(rows))
		extras := make([][]byte, len(rows))
		for i, r := range rows {
			tableIDs[i] = r.tableID
			tableNames[i] = r.tableName
			dbIDs[i] = r.dbID
			dbNames[i] = r.dbName
			accIDs[i] = 7
			if r.hasFK {
				// Non-empty valid constraint bytes are not required to test
				// pre-FK rejection; use a real empty/FK constraint only when needed.
				constraints[i] = nil
			}
			hasPKs[i] = r.hasPK
			extras[i] = r.extra
		}
		require.NoError(t, executor.AppendFixedRows(res, 0, tableIDs))
		require.NoError(t, executor.AppendStringRows(res, 1, tableNames))
		require.NoError(t, executor.AppendFixedRows(res, 2, dbIDs))
		require.NoError(t, executor.AppendStringRows(res, 3, dbNames))
		require.NoError(t, executor.AppendStringRows(res, 4, createSQLs))
		require.NoError(t, executor.AppendFixedRows(res, 5, accIDs))
		require.NoError(t, executor.AppendBytesRows(res, 6, constraints))
		require.NoError(t, executor.AppendFixedRows(res, 7, hasPKs))
		require.NoError(t, executor.AppendBytesRows(res, 8, extras))
		return res.GetResult()
	}

	makePitrResult := func(hours uint8) executor.Result {
		res := executor.NewMemResult([]types.Type{
			types.T_uint8.ToType(),
			types.T_varchar.ToType(),
		}, mpool.MustNewZero())
		res.NewBatchWithRowCount(1)
		require.NoError(t, executor.AppendFixedRows(res, 0, []uint8{hours}))
		require.NoError(t, executor.AppendStringRows(res, 1, []string{"h"}))
		return res.GetResult()
	}

	makeTx := func(rows ...tableRow) executor.TxnExecutor {
		return executor.NewMemTxnExecutor(func(sql string) (executor.Result, error) {
			if strings.Contains(sql, "FROM `mo_catalog`.`mo_tables`") {
				return makeTableRows(rows...), nil
			}
			if strings.Contains(sql, "FROM mo_catalog.mo_pitr") {
				return makePitrResult(3), nil
			}
			return executor.Result{}, nil
		}, nil)
	}

	encodePts := func(caseMode int64, db, tbl string) string {
		raw, err := JsonEncode(&PatternTuples{
			SourceCaseMode: caseMode,
			Pts: []*PatternTuple{{
				Source: PatternTable{Database: db, Table: tbl},
				Sink:   PatternTable{Database: "dst", Table: tbl},
			}},
		})
		require.NoError(t, err)
		return raw
	}

	t.Run("concrete pattern rejects evolved table", func(t *testing.T) {
		tx := makeTx(tableRow{dbID: 10, tableID: 100, dbName: "db1", tableName: "t1", hasPK: true, extra: evolvedExtra})
		err := ValidateTaskSourceEligibility(ctx, tx, 7, encodePts(0, "db1", "t1"), "", "")
		require.ErrorContains(t, err, "CDC does not support schema-evolved source table db1.t1")
	})

	t.Run("concrete pattern allows excluded evolved table", func(t *testing.T) {
		tx := makeTx(tableRow{dbID: 10, tableID: 100, dbName: "db1", tableName: "t1", hasPK: true, extra: evolvedExtra})
		err := ValidateTaskSourceEligibility(ctx, tx, 7, encodePts(0, "db1", "t1"), `^db1\.t1$`, "")
		require.NoError(t, err)
	})

	t.Run("db wildcard rejects evolved table and allows when excluded", func(t *testing.T) {
		tx := makeTx(
			tableRow{dbID: 10, tableID: 100, dbName: "db1", tableName: "ok_t", hasPK: true, extra: plainExtra},
			tableRow{dbID: 10, tableID: 101, dbName: "db1", tableName: "evo_t", hasPK: true, extra: evolvedExtra},
		)
		pts := encodePts(0, "db1", CDCPitrGranularity_All)
		err := ValidateTaskSourceEligibility(ctx, tx, 7, pts, "", "")
		require.ErrorContains(t, err, "CDC does not support schema-evolved source table db1.evo_t")

		require.NoError(t, ValidateTaskSourceEligibility(ctx, tx, 7, pts, `^db1\.evo_t$`, ""))
	})

	t.Run("account wildcard *.* rejects evolved table and allows when excluded", func(t *testing.T) {
		tx := makeTx(
			tableRow{dbID: 10, tableID: 100, dbName: "db1", tableName: "ok_t", hasPK: true, extra: plainExtra},
			tableRow{dbID: 20, tableID: 200, dbName: "db2", tableName: "evo_t", hasPK: true, extra: evolvedExtra},
		)
		pts := encodePts(0, CDCPitrGranularity_All, CDCPitrGranularity_All)
		err := ValidateTaskSourceEligibility(ctx, tx, 7, pts, "", "")
		require.ErrorContains(t, err, "CDC does not support schema-evolved source table db2.evo_t")

		require.NoError(t, ValidateTaskSourceEligibility(ctx, tx, 7, pts, `^db2\.evo_t$`, ""))
	})

	t.Run("table wildcard *.tbl rejects evolved table and allows when excluded", func(t *testing.T) {
		tx := makeTx(
			tableRow{dbID: 10, tableID: 100, dbName: "db1", tableName: "orders", hasPK: true, extra: evolvedExtra},
			tableRow{dbID: 20, tableID: 200, dbName: "db2", tableName: "other", hasPK: true, extra: evolvedExtra},
		)
		pts := encodePts(0, CDCPitrGranularity_All, "orders")
		err := ValidateTaskSourceEligibility(ctx, tx, 7, pts, "", "")
		require.ErrorContains(t, err, "CDC does not support schema-evolved source table db1.orders")

		require.NoError(t, ValidateTaskSourceEligibility(ctx, tx, 7, pts, `^db1\.orders$`, ""))
	})

	t.Run("mode 2 case-insensitive rejects evolved table and respects exclude", func(t *testing.T) {
		tx := makeTx(tableRow{dbID: 10, tableID: 100, dbName: "MixedDB", tableName: "EvoTbl", hasPK: true, extra: evolvedExtra})
		pts := encodePts(2, "mixeddb", "evotbl")
		err := ValidateTaskSourceEligibility(ctx, tx, 7, pts, "", "")
		require.ErrorContains(t, err, "CDC does not support schema-evolved source table MixedDB.EvoTbl")

		require.NoError(t, ValidateTaskSourceEligibility(ctx, tx, 7, pts, `^MixedDB\.EvoTbl$`, ""))
	})

	t.Run("corrupted extra_info fails closed", func(t *testing.T) {
		tx := makeTx(tableRow{dbID: 10, tableID: 100, dbName: "db1", tableName: "t1", hasPK: true, extra: []byte{0xff, 0xff, 0xff}})
		err := ValidateTaskSourceEligibility(ctx, tx, 7, encodePts(0, "db1", "t1"), "", "")
		require.Error(t, err)
	})

	t.Run("missing extra_info column fails closed", func(t *testing.T) {
		tx := executor.NewMemTxnExecutor(func(sql string) (executor.Result, error) {
			if strings.Contains(sql, "FROM `mo_catalog`.`mo_tables`") {
				res := executor.NewMemResult([]types.Type{
					types.T_uint64.ToType(),
					types.T_varchar.ToType(),
					types.T_uint64.ToType(),
					types.T_varchar.ToType(),
					types.T_varchar.ToType(),
					types.T_uint32.ToType(),
					types.T_blob.ToType(),
					types.T_bool.ToType(),
				}, mpool.MustNewZero())
				res.NewBatchWithRowCount(1)
				require.NoError(t, executor.AppendFixedRows(res, 0, []uint64{100}))
				require.NoError(t, executor.AppendStringRows(res, 1, []string{"t1"}))
				require.NoError(t, executor.AppendFixedRows(res, 2, []uint64{10}))
				require.NoError(t, executor.AppendStringRows(res, 3, []string{"db1"}))
				require.NoError(t, executor.AppendStringRows(res, 4, []string{""}))
				require.NoError(t, executor.AppendFixedRows(res, 5, []uint32{7}))
				require.NoError(t, executor.AppendBytesRows(res, 6, [][]byte{nil}))
				require.NoError(t, executor.AppendFixedRows(res, 7, []bool{true}))
				return res.GetResult(), nil
			}
			return executor.Result{}, nil
		}, nil)
		err := ValidateTaskSourceEligibility(ctx, tx, 7, encodePts(0, "db1", "t1"), "", "")
		require.ErrorContains(t, err, "missing extra_info column")
	})
}

func TestPatternTuplesCoversSource(t *testing.T) {
	pts := &PatternTuples{
		SourceCaseMode: 2,
		Pts: []*PatternTuple{
			{Source: PatternTable{Database: "SalesDB", Table: CDCPitrGranularity_All}},
			{Source: PatternTable{Database: CDCPitrGranularity_All, Table: "AuditLog"}},
		},
	}

	covered, err := pts.CoversSource("salesdb", "orders", "")
	require.NoError(t, err)
	require.True(t, covered)

	covered, err = pts.CoversSource("salesdb", "tmp_orders", `^salesdb\.tmp_`)
	require.NoError(t, err)
	require.False(t, covered)

	covered, err = pts.CoversSource("otherdb", "auditlog", "")
	require.NoError(t, err)
	require.True(t, covered)

	covered, err = pts.CoversSource("otherdb", "unrelated", "")
	require.NoError(t, err)
	require.False(t, covered)

	_, err = pts.CoversSource("salesdb", "orders", "[invalid")
	require.Error(t, err)
}
