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
