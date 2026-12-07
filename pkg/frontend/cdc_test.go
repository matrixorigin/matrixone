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
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/stretchr/testify/require"

	"github.com/DATA-DOG/go-sqlmock"
	gomysql "github.com/go-sql-driver/mysql"
	"github.com/golang/mock/gomock"
	"github.com/google/uuid"
	"github.com/prashantv/gostub"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/cdc"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/task"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/taskservice"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/errutil"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	ie "github.com/matrixorigin/matrixone/pkg/util/internalExecutor"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

func TestCDCCheckPitrGranularityPrimaryKeyValidation(t *testing.T) {
	stub := gostub.Stub(&getPitrLengthAndUnit, func(context.Context, BackgroundExec, string, string, string, string) (int64, string, bool, error) {
		return 24, "h", true, nil
	})
	defer stub.Reset()

	ctx := defines.AttachAccountId(context.Background(), 1)
	query := func(db, table string) string { return cdc.CollectCDCSourceCandidateSQL(1, db, table) }
	for _, tc := range []struct {
		name      string
		db, table string
		count     bool
		wantErr   bool
	}{
		{name: "single primary key", db: "db", table: "with_pk", count: true},
		{name: "composite primary key marker", db: "db", table: "composite", count: true},
		{name: "fake primary key rejected", db: "db", table: "without_pk", count: false, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bh := &backgroundExecTest{}
			bh.init()
			bh.sql2result[query(tc.db, tc.table)] = &MysqlResultSet{Columns: make([]Column, 8), Data: [][]interface{}{{uint64(1), tc.table, uint64(1), tc.db, "", uint32(1), []byte{}, tc.count}}}
			pts := &cdc.PatternTuples{Pts: []*cdc.PatternTuple{{Source: cdc.PatternTable{Database: tc.db, Table: tc.table}}}}
			err := CDCCheckPitrGranularity(ctx, bh, "acc", pts)
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}

	t.Run("foreign key child without primary key is skipped", func(t *testing.T) {
		constraint, err := (&engine.ConstraintDef{Cts: []engine.Constraint{&engine.ForeignKeyDef{
			Fkeys: []*plan.ForeignKeyDef{{Name: "fk", Cols: []uint64{1}, ForeignTbl: 2, ForeignCols: []uint64{1}}},
		}}}).MarshalBinary()
		require.NoError(t, err)
		bh := &backgroundExecTest{}
		bh.init()
		bh.sql2result[query("db", "child")] = &MysqlResultSet{Columns: make([]Column, 8), Data: [][]interface{}{{uint64(1), "child", uint64(1), "db", "", uint32(1), constraint, false}}}
		pts := &cdc.PatternTuples{Pts: []*cdc.PatternTuple{{Source: cdc.PatternTable{Database: "db", Table: "child"}}}}
		require.NoError(t, CDCCheckPitrGranularity(ctx, bh, "acc", pts))
	})

	t.Run("wildcard rejects discovered no primary key table", func(t *testing.T) {
		bh := &backgroundExecTest{}
		bh.init()
		pts := &cdc.PatternTuples{Pts: []*cdc.PatternTuple{
			{Source: cdc.PatternTable{Database: "db", Table: cdc.CDCPitrGranularity_All}},
		}}
		candidateSQL := cdc.CollectCDCSourceCandidateSQL(1, "db", cdc.CDCPitrGranularity_All)
		bh.sql2result[candidateSQL] = &MysqlResultSet{Columns: make([]Column, 8), Data: [][]interface{}{{uint64(1), "without_pk", uint64(1), "db", "", uint32(1), []byte{}, false}}}
		bh.sql2result[query("db", "without_pk")] = &MysqlResultSet{Columns: []Column{&MysqlColumn{}}, Data: [][]interface{}{{uint64(0)}}}
		err := CDCCheckPitrGranularityWithExclude(ctx, bh, "acc", pts, "")
		require.Error(t, err)
		require.Contains(t, err.Error(), "db.without_pk")
		require.Len(t, bh.executedSQLs, 1)
		require.Contains(t, bh.executedSQLs[0], "mo_columns")
		require.NotContains(t, bh.executedSQLs[0], "count(*)")
	})

	t.Run("wildcard applies raw exclude to discovered table", func(t *testing.T) {
		bh := &backgroundExecTest{}
		bh.init()
		pts := &cdc.PatternTuples{Pts: []*cdc.PatternTuple{
			{Source: cdc.PatternTable{Database: "db", Table: cdc.CDCPitrGranularity_All}},
		}}
		candidateSQL := cdc.CollectCDCSourceCandidateSQL(1, "db", cdc.CDCPitrGranularity_All)
		bh.sql2result[candidateSQL] = &MysqlResultSet{Columns: make([]Column, 8), Data: [][]interface{}{{uint64(1), "without_pk", uint64(1), "db", "", uint32(1), []byte{}, false}}}
		ctx := defines.AttachAccountId(context.Background(), 1)
		require.NoError(t, CDCCheckPitrGranularityWithExclude(ctx, bh, "acc", pts, `^db\.without_pk$`))
		require.Len(t, bh.executedSQLs, 1)
	})

	t.Run("mode two accepts mixed-case catalog source", func(t *testing.T) {
		bh := &backgroundExecTest{}
		bh.init()
		pts := &cdc.PatternTuples{
			SourceCaseMode: 2,
			Pts: []*cdc.PatternTuple{{
				Source: cdc.PatternTable{Database: "mixeddb", Table: "orders"},
			}},
		}
		candidateSQL := cdc.CollectCDCSourceCandidateSQL(1, "mixeddb", "orders", 2)
		bh.sql2result[candidateSQL] = &MysqlResultSet{Columns: make([]Column, 8), Data: [][]interface{}{{
			uint64(1), "Orders", uint64(1), "MixedDB", "", uint32(1), []byte{}, true,
		}}}
		require.NoError(t, CDCCheckPitrGranularity(ctx, bh, "acc", pts))
		require.Contains(t, bh.executedSQLs[0], "lower(tbl.reldatabase) IN ('mixeddb')")
		require.Contains(t, bh.executedSQLs[0], "lower(tbl.relname) IN ('orders')")
	})

	t.Run("mode two malformed identifier filters catalog superset locally", func(t *testing.T) {
		malformed := string([]byte{'1', 0xe9, 'A'})
		bh := &backgroundExecTest{}
		bh.init()
		pts := &cdc.PatternTuples{
			SourceCaseMode: 2,
			Pts: []*cdc.PatternTuple{{
				Source: cdc.PatternTable{Database: malformed, Table: "orders"},
			}},
		}
		candidateSQL := cdc.CollectCDCSourceCandidateSQL(1, malformed, "orders", 2)
		bh.sql2result[candidateSQL] = &MysqlResultSet{Columns: make([]Column, 8), Data: [][]interface{}{
			{uint64(1), "orders", uint64(1), "unrelated", "", uint32(1), []byte{}, false},
			{uint64(2), "orders", uint64(1), string([]byte{'1', 0xe9, 'a'}), "", uint32(1), []byte{}, true},
		}}
		require.NoError(t, CDCCheckPitrGranularity(ctx, bh, "acc", pts))
		require.Len(t, bh.executedSQLs, 1)
		require.NotContains(t, bh.executedSQLs[0], "lower(tbl.reldatabase)")
	})

	t.Run("mode two malformed wildcard ignores unrelated catalog candidates", func(t *testing.T) {
		malformed := string([]byte{'1', 0xe9, 'A'})
		bh := &backgroundExecTest{}
		bh.init()
		pts := &cdc.PatternTuples{
			SourceCaseMode: 2,
			Pts: []*cdc.PatternTuple{{
				Source: cdc.PatternTable{Database: malformed, Table: cdc.CDCPitrGranularity_All},
			}},
		}
		candidateSQL := cdc.CollectCDCSourceCandidateSQL(1, malformed, cdc.CDCPitrGranularity_All, 2)
		bh.sql2result[candidateSQL] = &MysqlResultSet{Columns: make([]Column, 8), Data: [][]interface{}{
			{uint64(1), "without_pk", uint64(1), "unrelated", "", uint32(1), []byte{}, false},
			{uint64(2), "with_pk", uint64(1), string([]byte{'1', 0xe9, 'a'}), "", uint32(1), []byte{}, true},
		}}
		require.NoError(t, CDCCheckPitrGranularity(ctx, bh, "acc", pts))
		require.Len(t, bh.executedSQLs, 1)
		require.NotContains(t, bh.executedSQLs[0], "lower(tbl.reldatabase)")
	})

	t.Run("catalog query error is returned", func(t *testing.T) {
		bh := &backgroundExecTest{}
		bh.init()
		wantErr := errors.New("catalog unavailable")
		bh.sql2err[query("db", "broken")] = wantErr
		pts := &cdc.PatternTuples{Pts: []*cdc.PatternTuple{{Source: cdc.PatternTable{Database: "db", Table: "broken"}}}}
		require.ErrorIs(t, CDCCheckPitrGranularity(ctx, bh, "acc", pts), wantErr)
	})

	t.Run("missing result is rejected", func(t *testing.T) {
		bh := &backgroundExecTest{}
		bh.init()
		pts := &cdc.PatternTuples{Pts: []*cdc.PatternTuple{{Source: cdc.PatternTable{Database: "db", Table: "missing_result"}}}}
		require.Error(t, CDCCheckPitrGranularity(ctx, bh, "acc", pts))
	})

	t.Run("malformed count is returned", func(t *testing.T) {
		bh := &backgroundExecTest{}
		bh.init()
		bh.sql2result[query("db", "malformed")] = &MysqlResultSet{Columns: make([]Column, 8), Data: [][]interface{}{{uint64(1), "malformed", uint64(1), "db", "", uint32(1), []byte{}, "not-a-bool"}}}
		pts := &cdc.PatternTuples{Pts: []*cdc.PatternTuple{{Source: cdc.PatternTable{Database: "db", Table: "malformed"}}}}
		require.Error(t, CDCCheckPitrGranularity(ctx, bh, "acc", pts))
	})
}

func TestCheckCDCSourcePrimaryKeyExcludeUsesCatalogSpelling(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), 1)
	valid := &MysqlResultSet{Columns: make([]Column, 8), Data: [][]interface{}{{
		uint64(1), "Orders", uint64(1), "Db", "", uint32(1), []byte{}, true,
	}}}
	bh := &backgroundExecTest{resultSets: []interface{}{valid}}
	bh.init()
	bh.resultSets = []interface{}{valid}
	// Mode 2 matches the catalog spelling case-insensitively. Exclude must be
	// evaluated against that same resolved spelling, as runtime discovery does.
	require.NoError(t, checkCDCSourcePrimaryKeyWithExclude(
		ctx, bh, "db", "orders", `^db[.]orders$`, int64(2)))
}

func TestCheckCDCSourcePrimaryKeySkipsEmptyResultSets(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), 1)
	query := cdc.CollectCDCSourceCandidateSQL(1, "db", "table")
	valid := &MysqlResultSet{Columns: make([]Column, 8), Data: [][]interface{}{{
		uint64(1), "table", uint64(1), "db", "", uint32(1), []byte{}, true,
	}}}
	bh := &backgroundExecTest{resultSets: []interface{}{
		&MysqlResultSet{},
		valid,
	}}
	bh.init()
	// Preserve the explicitly supplied result-set shape after init.
	bh.resultSets = []interface{}{&MysqlResultSet{}, valid}
	require.NoError(t, checkCDCSourcePrimaryKey(ctx, bh, "db", "table"))
	// A concrete candidate may be represented by more than one result set; an
	// empty first set must not prevent the later non-empty set from being read.
	require.Equal(t, query, bh.currentSql)
}

func TestCheckCDCSourcePrimaryKeyRejectsEmptyAndMalformedResults(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), 1)
	validRow := func(constraint interface{}, hasPK interface{}) *MysqlResultSet {
		return &MysqlResultSet{Columns: make([]Column, 8), Data: [][]interface{}{{
			uint64(1), "table", uint64(1), "db", "", uint32(1), constraint, hasPK,
		}}}
	}
	for _, tc := range []struct {
		name      string
		results   []interface{}
		wantError string
	}{
		{name: "no result sets", results: []interface{}{}, wantError: "no primary key"},
		{name: "only empty result set", results: []interface{}{&MysqlResultSet{}}, wantError: "no primary key"},
		{name: "invalid result type", results: []interface{}{struct{}{}}, wantError: "result set"},
		{name: "malformed foreign key", results: []interface{}{validRow([]byte{byte(engine.ForeignKey)}, true)}, wantError: ""},
		{name: "malformed primary key value", results: []interface{}{validRow([]byte{}, "not a bool")}, wantError: ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bh := &backgroundExecTest{resultSets: tc.results}
			bh.init()
			bh.resultSets = tc.results
			err := checkCDCSourcePrimaryKey(ctx, bh, "db", "table")
			require.Error(t, err)
			if tc.wantError != "" {
				require.Contains(t, err.Error(), tc.wantError)
			}
		})
	}
}

const testPermanentDetectorTask = "__test_permanent_dummy__"

// createMockTableDetector creates a mock TableDetector that never starts
// the background scan loop. Frontend tests only need registration semantics; the
// permanent callback makes every test registration non-initial.
func createMockTableDetector() *cdc.TableDetector {
	return &cdc.TableDetector{
		Mp: make(map[uint32]cdc.TblMap),
		Callbacks: map[string]cdc.TableCallback{
			testPermanentDetectorTask: func(map[uint32]cdc.TblMap) error {
				return nil
			},
		},
		CallBackAccountId: map[string]uint32{
			testPermanentDetectorTask: 1,
		},
		SubscribedAccountIds: map[uint32][]string{
			1: {testPermanentDetectorTask},
		},
		CallBackDbName: map[string][]string{
			testPermanentDetectorTask: {},
		},
		SubscribedDbNames: make(map[string][]string),
		CallBackTableName: map[string][]string{
			testPermanentDetectorTask: {},
		},
		SubscribedTableNames: make(map[string][]string),
	}
}

func Test_newCdcSqlFormat(t *testing.T) {
	id, _ := uuid.Parse("019111fd-aed1-70c0-8760-9abadd8f0f4a")
	d := time.Date(2024, 8, 2, 15, 20, 0, 0, time.UTC)
	sql := cdc.CDCSQLBuilder.InsertTaskSQL(
		3,
		id.String(),
		"task1",
		"src uri",
		"123",
		"dst uri",
		"mysql",
		"456",
		"ca path",
		"cert path",
		"key path",
		"db1:t1",
		"xfilter",
		"op filters",
		"error",
		"common",
		"",
		"",
		"conf path",
		d,
		"running",
		125,
		true,
		"yyy",
		"{}",
	)
	wantSql := "INSERT INTO mo_catalog.mo_cdc_task VALUES(3,\"019111fd-aed1-70c0-8760-9abadd8f0f4a\",\"task1\",\"src uri\",\"123\",\"dst uri\",\"mysql\",\"456\",\"ca path\",\"cert path\",\"key path\",\"db1:t1\",\"xfilter\",\"op filters\",\"error\",\"common\",\"\",\"\",\"conf path\",\"2024-08-02 15:20:00\",\"running\",125,\"125\",\"true\",\"yyy\",'{}',\"\",\"\",\"\",\"\")"
	assert.Equal(t, wantSql, sql)

	sql2 := cdc.CDCSQLBuilder.GetTaskSQL(3, id.String())
	wantSql2 := "SELECT sink_uri, sink_type, sink_password, tables, filters, start_ts, end_ts, no_full, additional_config FROM mo_catalog.mo_cdc_task WHERE account_id = 3 AND task_id = \"019111fd-aed1-70c0-8760-9abadd8f0f4a\""
	assert.Equal(t, wantSql2, sql2)

	sql3 := cdc.CDCSQLBuilder.DeleteWatermarkSQL(13, "task1")
	wantSql3 := "DELETE FROM `mo_catalog`.`mo_cdc_watermark` WHERE account_id = 13 AND task_id = 'task1'"
	assert.Equal(t, wantSql3, sql3)
}

func Test_getPatternTuples(t *testing.T) {
	//tables := []string{
	// - table level
	//  "db1.t1:db2.t2,db3.t3:db4.t4",
	//  "db1.t1,db3.t3:db4.t4",
	//  "db1.t1,db3.t3",
	//  "db1.t1:db2.t2,db1.t1:db4.t4", // error
	// - db level
	//  "db1:db2,db3:db4",
	//  "db1,db3:db4",
	// 	"db1,db3",
	// - account level
	//}

	type kase struct {
		tables  string
		level   string
		wantErr bool
		expect  *cdc.PatternTuples
	}

	kases := []kase{
		// table level
		{
			tables:  "db1.t1:db2.t2,db3.t3:db4.t4",
			level:   cdc.CDCPitrGranularity_Table,
			wantErr: false,
			expect: &cdc.PatternTuples{
				Pts: []*cdc.PatternTuple{
					{
						Source: cdc.PatternTable{
							Database: "db1",
							Table:    "t1",
						},
						Sink: cdc.PatternTable{
							Database: "db2",
							Table:    "t2",
						},
					},
					{
						Source: cdc.PatternTable{
							Database: "db3",
							Table:    "t3",
						},
						Sink: cdc.PatternTable{
							Database: "db4",
							Table:    "t4",
						},
					},
				},
			},
		},
		{
			tables:  "db1.t1,db3.t3:db4.t4",
			level:   cdc.CDCPitrGranularity_Table,
			wantErr: false,
			expect: &cdc.PatternTuples{
				Pts: []*cdc.PatternTuple{
					{
						Source: cdc.PatternTable{
							Database: "db1",
							Table:    "t1",
						},
						Sink: cdc.PatternTable{
							Database: "db1",
							Table:    "t1",
						},
					},
					{
						Source: cdc.PatternTable{
							Database: "db3",
							Table:    "t3",
						},
						Sink: cdc.PatternTable{
							Database: "db4",
							Table:    "t4",
						},
					},
				},
			},
		},
		{
			tables:  "db1.t1,db3.t3",
			level:   cdc.CDCPitrGranularity_Table,
			wantErr: false,
			expect: &cdc.PatternTuples{
				Pts: []*cdc.PatternTuple{
					{
						Source: cdc.PatternTable{
							Database: "db1",
							Table:    "t1",
						},
						Sink: cdc.PatternTable{
							Database: "db1",
							Table:    "t1",
						},
					},
					{
						Source: cdc.PatternTable{
							Database: "db3",
							Table:    "t3",
						},
						Sink: cdc.PatternTable{
							Database: "db3",
							Table:    "t3",
						},
					},
				},
			},
		},
		{
			tables:  "db1.t1:db2.t2,db1.t1:db4.t4",
			level:   cdc.CDCPitrGranularity_Table,
			wantErr: true,
		},

		// db level
		{
			tables:  "db1:db2,db3:db4",
			level:   cdc.CDCPitrGranularity_DB,
			wantErr: false,
			expect: &cdc.PatternTuples{
				Pts: []*cdc.PatternTuple{
					{
						Source: cdc.PatternTable{
							Database: "db1",
							Table:    cdc.CDCPitrGranularity_All,
						},
						Sink: cdc.PatternTable{
							Database: "db2",
							Table:    cdc.CDCPitrGranularity_All,
						},
					},
					{
						Source: cdc.PatternTable{
							Database: "db3",
							Table:    cdc.CDCPitrGranularity_All,
						},
						Sink: cdc.PatternTable{
							Database: "db4",
							Table:    cdc.CDCPitrGranularity_All,
						},
					},
				},
			},
		},
		{
			tables:  "db1,db3:db4",
			level:   cdc.CDCPitrGranularity_DB,
			wantErr: false,
			expect: &cdc.PatternTuples{
				Pts: []*cdc.PatternTuple{
					{
						Source: cdc.PatternTable{
							Database: "db1",
							Table:    cdc.CDCPitrGranularity_All,
						},
						Sink: cdc.PatternTable{
							Database: "db1",
							Table:    cdc.CDCPitrGranularity_All,
						},
					},
					{
						Source: cdc.PatternTable{
							Database: "db3",
							Table:    cdc.CDCPitrGranularity_All,
						},
						Sink: cdc.PatternTable{
							Database: "db4",
							Table:    cdc.CDCPitrGranularity_All,
						},
					},
				},
			},
		},
		{
			tables:  "db1,db3",
			level:   cdc.CDCPitrGranularity_DB,
			wantErr: false,
			expect: &cdc.PatternTuples{
				Pts: []*cdc.PatternTuple{
					{
						Source: cdc.PatternTable{
							Database: "db1",
							Table:    cdc.CDCPitrGranularity_All,
						},
						Sink: cdc.PatternTable{
							Database: "db1",
							Table:    cdc.CDCPitrGranularity_All,
						},
					},
					{
						Source: cdc.PatternTable{
							Database: "db3",
							Table:    cdc.CDCPitrGranularity_All,
						},
						Sink: cdc.PatternTable{
							Database: "db3",
							Table:    cdc.CDCPitrGranularity_All,
						},
					},
				},
			},
		},

		// account level
		{
			tables:  "",
			level:   cdc.CDCPitrGranularity_Account,
			wantErr: false,
			expect: &cdc.PatternTuples{
				Pts: []*cdc.PatternTuple{
					{
						Source: cdc.PatternTable{
							Database: cdc.CDCPitrGranularity_All,
							Table:    cdc.CDCPitrGranularity_All,
						},
						Sink: cdc.PatternTable{
							Database: cdc.CDCPitrGranularity_All,
							Table:    cdc.CDCPitrGranularity_All,
						},
					},
				},
			},
		},
	}

	isSame := func(pt0, pt1 *cdc.PatternTuples) {
		assert.Equal(t, len(pt0.Pts), len(pt1.Pts))
		for i := 0; i < len(pt0.Pts); i++ {
			assert.Equal(t, pt0.Pts[i].Source.Database, pt1.Pts[i].Source.Database)
			assert.Equal(t, pt0.Pts[i].Source.Table, pt1.Pts[i].Source.Table)
			assert.Equal(t, pt0.Pts[i].Sink.Database, pt1.Pts[i].Sink.Database)
			assert.Equal(t, pt0.Pts[i].Sink.Table, pt1.Pts[i].Sink.Table)
		}
	}

	for _, tkase := range kases {
		pts, err := CDCParsePitrGranularity(context.Background(), tkase.level, tkase.tables)
		if tkase.wantErr {
			assert.Errorf(t, err, tkase.tables)
		} else {
			assert.NoErrorf(t, err, tkase.tables)
			isSame(pts, tkase.expect)
		}
	}
}

func Test_handleCreateCdc(t *testing.T) {
	type args struct {
		ses     *Session
		execCtx *ExecCtx
		create  *tree.CreateCDC
	}

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ses := newTestSession(t, ctrl)
	defer ses.Close()

	ses.GetTxnCompileCtx().execCtx = &ExecCtx{
		reqCtx: context.Background(),
	}

	const kek = "0123456789abcdef"
	encryptedKey, err := cdc.AesCFBEncodeWithKey([]byte("abcdef0123456789"), []byte(kek))
	require.NoError(t, err)
	key := executor.NewMemResult([]types.Type{types.T_varchar.ToType()}, mpool.MustNewZero())
	key.NewBatchWithRowCount(1)
	require.NoError(t, executor.AppendStringRows(key, 0, []string{encryptedKey}))
	sourceTableResult := func(relID uint64, tblName string) executor.Result {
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
		require.NoError(t, executor.AppendFixedRows(res, 0, []uint64{relID}))
		require.NoError(t, executor.AppendStringRows(res, 1, []string{tblName}))
		require.NoError(t, executor.AppendFixedRows(res, 2, []uint64{100}))
		require.NoError(t, executor.AppendStringRows(res, 3, []string{"db1"}))
		require.NoError(t, executor.AppendStringRows(res, 4, []string{""}))
		require.NoError(t, executor.AppendFixedRows(res, 5, []uint32{0}))
		require.NoError(t, executor.AppendBytesRows(res, 6, [][]byte{nil}))
		require.NoError(t, executor.AppendFixedRows(res, 7, []bool{true}))
		return res.GetResult()
	}
	pitrResult := executor.NewMemResult([]types.Type{
		types.T_uint64.ToType(),
		types.T_varchar.ToType(),
	}, mpool.MustNewZero())
	pitrResult.NewBatchWithRowCount(1)
	require.NoError(t, executor.AppendFixedRows(pitrResult, 0, []uint64{3}))
	require.NoError(t, executor.AppendStringRows(pitrResult, 1, []string{"h"}))
	var statements []string
	pu := config.ParameterUnit{SV: &config.FrontendParameters{KeyEncryptionKey: kek}}
	pu.TaskService = &testTaskService{
		createTxn: executor.NewMemTxnExecutor(func(sql string) (executor.Result, error) {
			statements = append(statements, sql)
			switch len(statements) {
			case 1:
				if !strings.Contains(sql, "target_identity FROM mo_catalog.mo_cdc_watermark") {
					return executor.Result{}, fmt.Errorf("unexpected statement 1: %s", sql)
				}
				return executor.Result{}, nil
			case 2:
				if !strings.Contains(sql, "FROM `mo_catalog`.`mo_tables`") || !strings.Contains(sql, "'t1'") {
					return executor.Result{}, fmt.Errorf("unexpected statement 2: %s", sql)
				}
				return sourceTableResult(101, "t1"), nil
			case 3:
				if !strings.Contains(sql, "FROM `mo_catalog`.`mo_tables`") || !strings.Contains(sql, "'t2'") {
					return executor.Result{}, fmt.Errorf("unexpected statement 3: %s", sql)
				}
				return sourceTableResult(102, "t2"), nil
			case 4:
				if !strings.Contains(sql, "FROM mo_catalog.mo_pitr") {
					return executor.Result{}, fmt.Errorf("unexpected statement 4: %s", sql)
				}
				return pitrResult.GetResult(), nil
			case 5:
				if sql != cdc.CDCSQLBuilder.GetDataKeySQL(0, cdc.InitKeyId) {
					return executor.Result{}, fmt.Errorf("unexpected statement 5: %s", sql)
				}
				return key.GetResult(), nil
			default:
				if !strings.Contains(sql, "INSERT INTO mo_catalog.mo_cdc_task") {
					return executor.Result{}, fmt.Errorf("unexpected statement %d: %s", len(statements), sql)
				}
				return executor.Result{AffectedRows: 1}, nil
			}
		}, nil),
	}
	setPu("", &pu)

	create := &tree.CreateCDC{
		IfNotExists: false,
		TaskName:    "task1",
		SourceUri:   "mysql://root:111@127.0.0.1:6001",
		SinkType:    cdc.CDCSinkType_MySQL,
		SinkUri:     "mysql://root:111@127.0.0.1:3306",
		Tables:      "db1.t1:db1.t1,db1.t2",
		Option: []string{
			cdc.CDCRequestOptions_Level,
			cdc.CDCPitrGranularity_Table,
			"Account",
			sysAccountName,
			cdc.CDCRequestOptions_Exclude,
			"db2.t3,db2.t4",
			cdc.CDCTaskExtraOptions_InitSnapshotSplitTxn,
			"false",
			cdc.CDCTaskExtraOptions_MaxSqlLength,
			fmt.Sprintf("%d", cdc.CDCDefaultTaskExtra_MaxSQLLen),
			cdc.CDCTaskExtraOptions_SendSqlTimeout,
			cdc.CDCDefaultSendSqlTimeout,
			cdc.CDCRequestOptions_StartTs,
			"2025-01-03 15:20:00",
			cdc.CDCRequestOptions_EndTs,
			"2025-01-03 16:20:00",
		},
	}

	ses.GetTxnCompileCtx().execCtx.stmt = create

	stubCheckPitr := gostub.Stub(&CDCCheckPitrGranularity, func(ctx context.Context, bh BackgroundExec, accName string, pts *cdc.PatternTuples, minLength ...int64) error {
		return nil
	})
	defer stubCheckPitr.Reset()
	stubCheckPitrWithExclude := gostub.Stub(&CDCCheckPitrGranularityWithExclude, func(ctx context.Context, bh BackgroundExec, accName string, pts *cdc.PatternTuples, exclude string, minLength ...int64) error {
		return nil
	})
	defer stubCheckPitrWithExclude.Reset()

	stubOpenDbConn := gostub.Stub(&cdc.OpenDbConn, func(_ context.Context, user, password string, ip string, port int, timeout string) (*sql.DB, error) {
		db, mock, dbErr := sqlmock.New()
		if dbErr != nil {
			return nil, dbErr
		}
		mock.ExpectClose()
		return db, nil
	})
	defer stubOpenDbConn.Reset()

	tests := []struct {
		name    string
		args    args
		wantErr assert.ErrorAssertionFunc
	}{
		{
			name: "t1",
			args: args{
				ses:     ses,
				execCtx: ses.GetTxnCompileCtx().execCtx,
				create:  create,
			},
			wantErr: assert.NoError,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err = execInFrontend(tt.args.ses, tt.args.execCtx)
			tt.wantErr(t, err, fmt.Sprintf("handleCreateCdc(%v, %v, %v)", tt.args.ses, tt.args.execCtx, tt.args.create))
		})
	}

	require.Len(t, statements, 6)
}

func Test_doCreateCdc_invalidStartTs(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ses := newTestSession(t, ctrl)
	defer ses.Close()

	pu := config.ParameterUnit{}
	pu.TaskService = &testTaskService{}
	setPu("", &pu)

	stubCheckPitr := gostub.Stub(&CDCCheckPitrGranularity, func(ctx context.Context, bh BackgroundExec, accName string, pts *cdc.PatternTuples, minLength ...int64) error {
		return nil
	})
	defer stubCheckPitr.Reset()
	stubCheckPitrWithExclude := gostub.Stub(&CDCCheckPitrGranularityWithExclude, func(ctx context.Context, bh BackgroundExec, accName string, pts *cdc.PatternTuples, exclude string, minLength ...int64) error {
		return nil
	})
	defer stubCheckPitrWithExclude.Reset()

	stubOpenDbConn := gostub.Stub(&cdc.OpenDbConn, func(_ context.Context, _, _, _ string, _ int, _ string) (*sql.DB, error) {
		db, mock, dbErr := sqlmock.New()
		if dbErr != nil {
			return nil, dbErr
		}
		mock.ExpectClose()
		return db, nil
	})
	defer stubOpenDbConn.Reset()

	create := &tree.CreateCDC{
		IfNotExists: false,
		TaskName:    "task1",
		SourceUri:   "mysql://root:111@127.0.0.1:6001",
		SinkType:    cdc.CDCSinkType_MySQL,
		SinkUri:     "mysql://root:111@127.0.0.1:3306",
		Tables:      "db1.t1:db1.t1,db1.t2",
		Option: []string{
			cdc.CDCRequestOptions_Level,
			cdc.CDCPitrGranularity_Table,
			"Account",
			sysAccountName,
			cdc.CDCRequestOptions_Exclude,
			"db2.t3,db2.t4",
			cdc.CDCTaskExtraOptions_InitSnapshotSplitTxn,
			"false",
			cdc.CDCTaskExtraOptions_MaxSqlLength,
			fmt.Sprintf("%d", cdc.CDCDefaultTaskExtra_MaxSQLLen),
			cdc.CDCTaskExtraOptions_SendSqlTimeout,
			cdc.CDCDefaultSendSqlTimeout,
			cdc.CDCRequestOptions_StartTs,
			"123456",
		},
	}
	err := handleCreateCDCTaskRequest(context.Background(), ses, create)
	assert.Error(t, err)

	create.Option = []string{
		cdc.CDCRequestOptions_Level,
		cdc.CDCPitrGranularity_Account,
		cdc.CDCRequestOptions_StartTs,
		"2025-01-03 15:20:00",
		cdc.CDCRequestOptions_EndTs,
		"2025-01-03 14:20:00",
	}
	err = handleCreateCDCTaskRequest(context.Background(), ses, create)
	assert.Error(t, err)
}

// setupCreateCDCTimestampTest stubs the source/sink connection probe and the
// PITR admission so option validation reaches the StartTs/EndTs handling, and
// returns a CreateCDC request builder that always carries a valid table level.
func setupCreateCDCTimestampTest(t *testing.T) (newCreate func(option ...string) *tree.CreateCDC) {
	pu := config.ParameterUnit{}
	pu.TaskService = &testTaskService{}
	setPu("", &pu)

	stubCheckPitr := gostub.Stub(&CDCCheckPitrGranularity, func(ctx context.Context, bh BackgroundExec, accName string, pts *cdc.PatternTuples, minLength ...int64) error {
		return nil
	})
	t.Cleanup(stubCheckPitr.Reset)
	stubCheckPitrWithExclude := gostub.Stub(&CDCCheckPitrGranularityWithExclude, func(ctx context.Context, bh BackgroundExec, accName string, pts *cdc.PatternTuples, exclude string, minLength ...int64) error {
		return nil
	})
	t.Cleanup(stubCheckPitrWithExclude.Reset)

	stubOpenDbConn := gostub.Stub(&cdc.OpenDbConn, func(_ context.Context, _, _, _ string, _ int, _ string) (*sql.DB, error) {
		db, mock, dbErr := sqlmock.New()
		if dbErr != nil {
			return nil, dbErr
		}
		mock.ExpectClose()
		return db, nil
	})
	t.Cleanup(stubOpenDbConn.Reset)

	levelOpt := []string{cdc.CDCRequestOptions_Level, cdc.CDCPitrGranularity_Table}
	return func(option ...string) *tree.CreateCDC {
		return &tree.CreateCDC{
			TaskName:  "task1",
			SourceUri: "mysql://root:111@127.0.0.1:6001",
			SinkType:  cdc.CDCSinkType_MySQL,
			SinkUri:   "mysql://root:111@127.0.0.1:3306",
			Tables:    "db1.t1:db1.t1",
			Option:    append(levelOpt, option...),
		}
	}
}

// Test_doCreateCdc_startTsEndTsFractionalPrecision locks the documented
// persistence contract in the frontend option-validation path: fractional
// RFC3339 boundaries persist at full precision for both options.
func Test_doCreateCdc_startTsEndTsFractionalPrecision(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ses := newTestSession(t, ctrl)
	defer ses.Close()

	newCreate := setupCreateCDCTimestampTest(t)

	var opts CDCCreateTaskOptions
	create := newCreate(
		cdc.CDCRequestOptions_StartTs, "2026-11-06T03:02:35.123Z",
		cdc.CDCRequestOptions_EndTs, "2026-11-07T03:02:35.123456789Z",
	)
	require.NoError(t, opts.ValidateAndFill(context.Background(), ses, create))
	require.Equal(t, "2026-11-06T03:02:35.123Z", opts.StartTs)
	require.Equal(t, "2026-11-07T03:02:35.123456789Z", opts.EndTs)
}

// Test_doCreateCdc_startTsEndTsZoneDisclosureError locks the documented
// diagnostic contract in the frontend option-validation path: an invalid
// StartTs or EndTs value fails with an error that discloses the
// session-time-zone interpretation of the unzoned format.
func Test_doCreateCdc_startTsEndTsZoneDisclosureError(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ses := newTestSession(t, ctrl)
	defer ses.Close()

	newCreate := setupCreateCDCTimestampTest(t)

	var opts CDCCreateTaskOptions
	err := opts.ValidateAndFill(context.Background(), ses, newCreate(
		cdc.CDCRequestOptions_StartTs, "123456",
	))
	require.ErrorContains(t, err, "interpreted in the session time zone")

	err = opts.ValidateAndFill(context.Background(), ses, newCreate(
		cdc.CDCRequestOptions_EndTs, "not-a-time",
	))
	require.ErrorContains(t, err, "interpreted in the session time zone")
}

type testTaskData struct {
	metadata task.TaskMetadata
	details  *task.Details
	status   task.TaskStatus
}

var _ taskservice.TaskService = new(testTaskService)

type testTaskService struct {
	createTxn             executor.TxnExecutor
	data                  []testTaskData
	db                    *sql.DB
	dTask                 []task.DaemonTask
	curDTaskId            int
	taskKeyMap            map[taskservice.CDCTaskKey]struct{}
	sqlExec               taskservice.SqlExecutor
	heartbeatDaemonTaskFn func(context.Context, task.DaemonTask) error
}

func (*testTaskService) SQLTaskService() taskservice.TaskService { return nil }

func TestDaemonClaimFenceRejectsRetiredLocalGeneration(t *testing.T) {
	var (
		mu           sync.Mutex
		seen         []time.Time
		seenStatuses []task.TaskStatus
	)
	service := &testTaskService{
		heartbeatDaemonTaskFn: func(_ context.Context, claim task.DaemonTask) error {
			mu.Lock()
			seen = append(seen, claim.LastRun)
			seenStatuses = append(seenStatuses, claim.TaskStatus)
			mu.Unlock()
			return nil
		},
	}
	exec := &CDCTaskExecutor{taskService: service}
	first := task.DaemonTask{LastRun: time.Unix(100, 0), TaskStatus: task.TaskStatus_Running}
	second := task.DaemonTask{LastRun: time.Unix(200, 0), TaskStatus: task.TaskStatus_RestartRequested}

	exec.UpdateDaemonTaskClaim(first)
	firstFence := exec.currentDaemonClaimFence()
	exec.UpdateDaemonTaskClaim(second)
	secondFence := exec.currentDaemonClaimFence()
	second.TaskStatus = task.TaskStatus_Running
	exec.UpdateDaemonTaskClaim(second)

	require.NotSame(t, firstFence, secondFence)
	require.Same(t, secondFence, exec.currentDaemonClaimFence())
	require.True(t, cdc.IsOwnerFenceLostError(firstFence.Check(context.Background())))
	require.NoError(t, secondFence.Check(context.Background()))
	require.Equal(t, []time.Time{second.LastRun}, seen,
		"retired local generations must fail before a taskservice round trip")
	require.Equal(t, []task.TaskStatus{task.TaskStatus_Running}, seenStatuses,
		"the same fence must advance from startup request authority to Running")
}

func TestCapInitialSnapshotEpoch(t *testing.T) {
	candidate := types.BuildTS(200, 1)
	require.Equal(t, candidate, capInitialSnapshotEpoch(candidate, types.TS{}))
	require.Equal(t, candidate, capInitialSnapshotEpoch(candidate, types.BuildTS(300, 1)))
	require.Equal(t, types.BuildTS(100, 1), capInitialSnapshotEpoch(candidate, types.BuildTS(100, 1)))
}

func TestValidateStableInitialSnapshotProtocol(t *testing.T) {
	require.NoError(t, validateStableInitialSnapshotProtocol(
		context.Background(), false, defines.MORPCVersion46))
	require.NoError(t, validateStableInitialSnapshotProtocol(
		context.Background(), true, defines.MORPCVersion58))
	err := validateStableInitialSnapshotProtocol(
		context.Background(), true, defines.MORPCVersion57)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported))
	require.Error(t, validateStableInitialSnapshotProtocol(
		context.Background(), true, defines.MORPCVersion48))
}

func TestValidateLosslessNoFullStartProtocolBoundary(t *testing.T) {
	err := validateLosslessNoFullStartProtocol(
		context.Background(), defines.MORPCVersion93)
	require.ErrorContains(t, err, "protocol version 94")
	require.NoError(t, validateLosslessNoFullStartProtocol(
		context.Background(), defines.MORPCVersion94))
}

func (ts *testTaskService) TruncateCompletedTasks(ctx context.Context) error {
	//TODO implement me
	panic("implement me")
}

func (ts *testTaskService) AddCDCTask(ctx context.Context,
	metadata task.TaskMetadata,
	details *task.Details,
	callback taskservice.CDCTaskWriter) (int, error) {
	ts.data = append(ts.data, testTaskData{
		metadata: metadata,
		details:  details,
	})
	return callback(ctx, ts.createTxn)
}

func (ts *testTaskService) UpdateCDCTask(
	ctx context.Context,
	status task.TaskStatus,
	callback func(context.Context, task.TaskStatus, map[taskservice.CDCTaskKey]struct{}, taskservice.SqlExecutor) (int, error),
	condition ...taskservice.Condition) (int, error) {
	ts.data = append(ts.data, testTaskData{
		status: status,
	})
	return callback(ctx, status, ts.taskKeyMap, ts.sqlExec)
}

func (ts *testTaskService) Close() error {
	//TODO implement me
	panic("implement me")
}

func (ts *testTaskService) CreateAsyncTask(ctx context.Context, metadata task.TaskMetadata) error {
	//TODO implement me
	panic("implement me")
}

func (ts *testTaskService) CreateBatch(ctx context.Context, metadata []task.TaskMetadata) error {
	//TODO implement me
	panic("implement me")
}

func (ts *testTaskService) CreateCronTask(ctx context.Context, task task.TaskMetadata, cronExpr string) error {
	//TODO implement me
	panic("implement me")
}

func (ts *testTaskService) Allocate(ctx context.Context, value task.AsyncTask, taskRunner string) error {
	//TODO implement me
	panic("implement me")
}

func (ts *testTaskService) Complete(ctx context.Context, taskRunner string, task task.AsyncTask, result task.ExecuteResult) error {
	//TODO implement me
	panic("implement me")
}

func (ts *testTaskService) Heartbeat(ctx context.Context, task task.AsyncTask) error {
	//TODO implement me
	panic("implement me")
}

func (ts *testTaskService) QueryAsyncTask(ctx context.Context, condition ...taskservice.Condition) ([]task.AsyncTask, error) {
	//TODO implement me
	panic("implement me")
}

func (ts *testTaskService) QueryCronTask(ctx context.Context, condition ...taskservice.Condition) ([]task.CronTask, error) {
	//TODO implement me
	panic("implement me")
}

func (ts *testTaskService) CreateDaemonTask(ctx context.Context, value task.TaskMetadata, details *task.Details) error {
	//TODO implement me
	panic("implement me")
}

func (ts *testTaskService) QueryDaemonTask(ctx context.Context, conds ...taskservice.Condition) ([]task.DaemonTask, error) {
	return []task.DaemonTask{ts.dTask[ts.curDTaskId]}, nil
}

func (ts *testTaskService) UpdateDaemonTask(ctx context.Context, tasks []task.DaemonTask, cond ...taskservice.Condition) (int, error) {
	//TODO implement me
	panic("implement me")
}

func (ts *testTaskService) UpdateDaemonTaskError(context.Context, task.DaemonTask, bool) (int, error) {
	panic("unexpected UpdateDaemonTaskError")
}

func (ts *testTaskService) RequestDaemonTaskStatus(context.Context, task.DaemonTask, task.TaskStatus) (int, error) {
	panic("unexpected RequestDaemonTaskStatus")
}

func (ts *testTaskService) UpdateDaemonTaskStatus(
	ctx context.Context,
	taskID uint64,
	status task.TaskStatus,
	updateAt time.Time,
	endAt time.Time,
	cond ...taskservice.Condition,
) (int, error) {
	//TODO implement me
	panic("implement me")
}

func (ts *testTaskService) HeartbeatDaemonTask(ctx context.Context, task task.DaemonTask) error {
	if ts.heartbeatDaemonTaskFn != nil {
		return ts.heartbeatDaemonTaskFn(ctx, task)
	}
	panic("implement me")
}

func (ts *testTaskService) ValidateDaemonTask(ctx context.Context, task task.DaemonTask) error {
	if ts.heartbeatDaemonTaskFn != nil {
		return ts.heartbeatDaemonTaskFn(ctx, task)
	}
	panic("implement me")
}

func (ts *testTaskService) StartScheduleCronTask() {
}

func (ts *testTaskService) StartScheduleSQLTask() {
}

func (ts *testTaskService) StopScheduleCronTask() {
}

func (ts *testTaskService) StopScheduleSQLTask() {
}

func (ts *testTaskService) GetStorage() taskservice.TaskStorage {
	//TODO implement me
	panic("implement me")
}

var _ taskservice.SqlExecutor = new(testSqlExecutor)

type testSqlExecutor struct {
	db     *sql.DB
	genIdx func(sql string) int
}

func (sExec *testSqlExecutor) PrepareContext(ctx context.Context, query string) (*sql.Stmt, error) {
	return sExec.db.PrepareContext(ctx, query)
}

func (sExec *testSqlExecutor) ExecContext(ctx context.Context, query string, args ...interface{}) (sql.Result, error) {
	return sExec.db.ExecContext(ctx, query, args...)
}

func (sExec *testSqlExecutor) QueryContext(ctx context.Context, query string, args ...interface{}) (*sql.Rows, error) {
	return sExec.db.QueryContext(ctx, query, args...)
}

var _ ie.InternalExecutor = new(testIE)
var _ ie.InternalExecutorWithStatus = new(testIE)

type testIE struct {
	db     *sql.DB
	genIdx func(sql string) int
}

func (tie *testIE) Exec(ctx context.Context, s string, options ie.SessionOverrideOptions) error {
	_, err := tie.db.Exec(s)
	return err
}

func (tie *testIE) ExecWithStatus(ctx context.Context, s string, options ie.SessionOverrideOptions) (ie.InternalExecStatus, error) {
	res, err := tie.db.Exec(s)
	if err != nil {
		return ie.InternalExecStatus{}, err
	}
	rows, err := res.RowsAffected()
	if err != nil {
		return ie.InternalExecStatus{}, err
	}
	return ie.InternalExecStatus{AffectedRows: uint64(rows)}, nil
}

func (tie *testIE) Query(ctx context.Context, s string, options ie.SessionOverrideOptions) ie.InternalExecResult {
	rows, err := tie.db.Query(s)
	if err != nil || rows != nil && rows.Err() != nil {
		panic(err)
	}

	idx := tie.genIdx(s)
	rowValues := make([]any, 0)
	if rows.Next() {
		if idx == mSqlIdx1 || idx == mSqlIdx50 {
			sinkUri := ""
			sinkType := ""
			sinkPwd := ""
			tables := ""
			filters := ""
			startTs := ""
			endTs := ""
			noFull := ""
			additionalConfig := ""
			err = rows.Scan(
				&sinkUri,
				&sinkType,
				&sinkPwd,
				&tables,
				&filters,
				&startTs,
				&endTs,
				&noFull,
				&additionalConfig)
			if err != nil {
				panic(err)
			}
			rowValues = append(rowValues, sinkUri)
			rowValues = append(rowValues, sinkType)
			rowValues = append(rowValues, sinkPwd)
			rowValues = append(rowValues, tables)
			rowValues = append(rowValues, filters)
			rowValues = append(rowValues, startTs)
			rowValues = append(rowValues, endTs)
			rowValues = append(rowValues, noFull)
			rowValues = append(rowValues, additionalConfig)
		} else if idx == mSqlIdx2 {
			dbId := uint64(0)
			tableId := uint64(0)
			err = rows.Scan(
				&dbId,
				&tableId,
			)
			if err != nil {
				panic(err)
			}
			rowValues = append(rowValues, dbId)
			rowValues = append(rowValues, tableId)
		} else if idx == mSqlIdx3 {
			tableIdStr := ""
			watermark := ""
			err = rows.Scan(
				&tableIdStr,
				&watermark,
			)
			if err != nil {
				panic(err)
			}
			rowValues = append(rowValues, tableIdStr, watermark)
		} else if idx == mSqlIdx5 {
			watermark := ""
			err = rows.Scan(
				&watermark,
			)
			if err != nil {
				panic(err)
			}
			rowValues = append(rowValues, watermark)
		} else {
			panic(fmt.Sprintf("invalid idx: %d", idx))
		}
	} else if strings.Contains(strings.ToLower(s), "select pending_source_table_id, target_identity from mo_catalog.mo_cdc_watermark limit 0") {
		// Capability probes intentionally return an empty result set. Keep the
		// row-bearing fixture strict for all other queries, while allowing this
		// zero-row probe to exercise the production empty-result path.
		return &testIER{rows: rows}
	} else {
		panic("must have data")
	}

	return &testIER{
		rows:      rows,
		rowValues: rowValues,
	}
}

var _ ie.InternalExecResult = new(testIER)

type testIER struct {
	rows      *sql.Rows
	rowValues []any
}

func (tier *testIER) Error() error {
	return nil
}

func (tier *testIER) ColumnCount() uint64 {
	cols, err := tier.rows.Columns()
	if err != nil {
		panic(err)
	}
	return uint64(len(cols))
}

func (tier *testIER) Column(ctx context.Context, u uint64) (string, uint8, bool, error) {
	//TODO implement me
	panic("implement me")
}

func (tier *testIER) RowCount() uint64 {
	if len(tier.rowValues) == 0 {
		return 0
	}
	return 1
}

func (tier *testIER) Row(ctx context.Context, u uint64) ([]interface{}, error) {
	//TODO implement me
	panic("implement me")
}

func (tier *testIER) Value(ctx context.Context, u uint64, u2 uint64) (interface{}, error) {
	//TODO implement me
	panic("implement me")
}

func (tier *testIER) GetUint64(ctx context.Context, u uint64, col uint64) (uint64, error) {
	s := tier.rowValues[col].(uint64)
	return s, nil
}

func (tier *testIER) GetFloat64(ctx context.Context, u uint64, u2 uint64) (float64, error) {
	//TODO implement me
	panic("implement me")
}

func (tier *testIER) GetString(ctx context.Context, row uint64, col uint64) (string, error) {
	s := tier.rowValues[col].(string)
	return s, nil
}

func (tie *testIE) ApplySessionOverride(options ie.SessionOverrideOptions) {
	//TODO implement me
	panic("implement me")
}

var _ ie.InternalExecutor = new(captureExecContextIE)
var _ ie.InternalExecutorWithStatus = new(captureExecContextIE)

type captureExecContextIE struct {
	execCtxErr       error
	execErr          error
	execSQL          string
	execSQLs         []string
	querySQL         string
	affectedRows     uint64
	hasAffectedRows  bool
	catalogState     string
	catalogErrMsg    string
	catalogStateRows uint64
	queryErr         error
}

func (e *captureExecContextIE) Exec(ctx context.Context, sql string, options ie.SessionOverrideOptions) error {
	e.execCtxErr = ctx.Err()
	e.execSQL = sql
	e.execSQLs = append(e.execSQLs, sql)
	return e.execErr
}

func (e *captureExecContextIE) ExecWithStatus(ctx context.Context, sql string, options ie.SessionOverrideOptions) (ie.InternalExecStatus, error) {
	affectedRows := uint64(1)
	if e.hasAffectedRows {
		affectedRows = e.affectedRows
	}
	e.execCtxErr = ctx.Err()
	e.execSQL = sql
	e.execSQLs = append(e.execSQLs, sql)
	return ie.InternalExecStatus{AffectedRows: affectedRows}, e.execErr
}

func (e *captureExecContextIE) Query(ctx context.Context, sql string, options ie.SessionOverrideOptions) ie.InternalExecResult {
	e.querySQL = sql
	return &cdcStateQueryResult{
		err:    e.queryErr,
		state:  e.catalogState,
		errMsg: e.catalogErrMsg,
		rows:   e.catalogStateRows,
	}
}

func (e *captureExecContextIE) ApplySessionOverride(options ie.SessionOverrideOptions) {
}

func (e *captureExecContextIE) containsExecutedSQL(part string) bool {
	for _, sql := range e.execSQLs {
		if strings.Contains(sql, part) {
			return true
		}
	}
	return false
}

type captureExecOnlyIE struct {
	execSQL string
	execErr error
}

func (e *captureExecOnlyIE) Exec(ctx context.Context, sql string, options ie.SessionOverrideOptions) error {
	e.execSQL = sql
	return e.execErr
}

func (e *captureExecOnlyIE) Query(ctx context.Context, sql string, options ie.SessionOverrideOptions) ie.InternalExecResult {
	panic("unexpected query")
}

func (e *captureExecOnlyIE) ApplySessionOverride(options ie.SessionOverrideOptions) {
}

type nilQueryResultIE struct {
	captureExecContextIE
}

func (e *nilQueryResultIE) Query(ctx context.Context, sql string, options ie.SessionOverrideOptions) ie.InternalExecResult {
	e.querySQL = sql
	return nil
}

type cdcStateQueryResult struct {
	err    error
	state  string
	errMsg string
	rows   uint64
}

func (r *cdcStateQueryResult) Error() error {
	return r.err
}

func (r *cdcStateQueryResult) ColumnCount() uint64 {
	return 2
}

func (r *cdcStateQueryResult) Column(ctx context.Context, u uint64) (string, uint8, bool, error) {
	return "state", uint8(defines.MYSQL_TYPE_VARCHAR), false, nil
}

func (r *cdcStateQueryResult) RowCount() uint64 {
	return r.rows
}

func (r *cdcStateQueryResult) Row(ctx context.Context, u uint64) ([]interface{}, error) {
	return []interface{}{r.state, r.errMsg}, nil
}

func (r *cdcStateQueryResult) Value(ctx context.Context, u uint64, u2 uint64) (interface{}, error) {
	if u2 == 0 {
		return r.state, nil
	}
	return r.errMsg, nil
}

func (r *cdcStateQueryResult) GetUint64(ctx context.Context, u uint64, u2 uint64) (uint64, error) {
	panic("unexpected GetUint64")
}

func (r *cdcStateQueryResult) GetFloat64(ctx context.Context, u uint64, u2 uint64) (float64, error) {
	panic("unexpected GetFloat64")
}

func (r *cdcStateQueryResult) GetString(ctx context.Context, u uint64, u2 uint64) (string, error) {
	if u2 == 0 {
		return r.state, nil
	}
	return r.errMsg, nil
}

const (
	mSqlIdx1 int = iota
	mSqlIdx2
	mSqlIdx3
	mSqlIdx4
	mSqlIdx5
	mSqlIdx6
	mSqlIdx7
	mSqlIdx8
	mSqlIdx9
	mSqlIdx10
	mSqlIdx11
	mSqlIdx12
	mSqlIdx13
	mSqlIdx14
	mSqlIdx15
	mSqlIdx16
	mSqlIdx17
	mSqlIdx18
	mSqlIdx19
	mSqlIdx20
	mSqlIdx21
	mSqlIdx22
	mSqlIdx23
	mSqlIdx24
	mSqlIdx25
	mSqlIdx26
	mSqlIdx27
	mSqlIdx28
	mSqlIdx29
	mSqlIdx30
	mSqlIdx31
	mSqlIdx32
	mSqlIdx33
	mSqlIdx34
	mSqlIdx35
	mSqlIdx36
	mSqlIdx37
	mSqlIdx38
	mSqlIdx39
	mSqlIdx40
	mSqlIdx41
	mSqlIdx42
	mSqlIdx43
	mSqlIdx44
	mSqlIdx45
	mSqlIdx46
	mSqlIdx47
	mSqlIdx48
	mSqlIdx49
	mSqlIdx50
)

func TestCDCCreateTaskDetailsPreserveIdentity(t *testing.T) {
	opts := &CDCCreateTaskOptions{
		TaskId: "task-id", TaskName: "task-name",
		UserInfo: &CDCUserInfo{AccountId: 42, AccountName: "tenant", UserName: "user"},
	}
	details, err := opts.BuildTaskDetails()
	require.NoError(t, err)
	require.Equal(t, uint32(42), details.AccountID)
	require.Equal(t, "tenant", details.Account)
	require.Equal(t, "user", details.Username)
	require.Equal(t, "task-id", details.GetCreateCdc().TaskId)
	require.Equal(t, "task-name", details.GetCreateCdc().TaskName)
	require.Equal(t, []*task.Account{{Id: 42, Name: "tenant"}}, details.GetCreateCdc().Accounts)
}

func TestCDCCreateTaskMetadataUsesCapabilityFence(t *testing.T) {
	legacy := (&CDCCreateTaskOptions{TaskId: "legacy"}).BuildTaskMetadata()
	require.Equal(t, task.TaskCode_InitCdc, legacy.Executor)

	stableOpts := fmt.Sprintf(
		`{"%s":"%s","%s":"%s"}`,
		cdc.CDCTaskExtraOptions_InitialSnapshotProtocol,
		cdc.CDCInitialSnapshotProtocolStableEpoch,
		cdc.CDCTaskExtraOptions_GenerationProtocol,
		cdc.CDCGenerationAwareProtocolV2,
	)
	stable := (&CDCCreateTaskOptions{
		TaskId:    "stable",
		ExtraOpts: stableOpts,
	}).BuildTaskMetadata()
	require.Equal(t, task.TaskCode_InitCdcSourcePatternV1, stable.Executor)

	noFull := (&CDCCreateTaskOptions{
		TaskId: "no-full", NoFull: true, ExtraOpts: stableOpts,
	}).BuildTaskMetadata()
	require.Equal(t, task.TaskCode_InitCdcSourcePatternV1, noFull.Executor)
	lossless := (&CDCCreateTaskOptions{
		TaskId: "no-full-hlc", NoFull: true,
		ExtraOpts: fmt.Sprintf(`{"%s":"%s","%s":"%s"}`, cdc.CDCTaskExtraOptions_InitialSnapshotProtocol, cdc.CDCInitialSnapshotProtocolNoFullHLC, cdc.CDCTaskExtraOptions_GenerationProtocol, cdc.CDCGenerationAwareProtocolV2),
	}).BuildTaskMetadata()
	require.Equal(t, task.TaskCode_InitCdcSourcePatternV1, lossless.Executor)
}

func TestCDCCreateTaskOptionsSetNoFullStartTS(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	snapshot := timestamp.Timestamp{PhysicalTime: time.Date(2026, 9, 9, 1, 2, 3, 456789000, time.UTC).UnixNano()}

	opts := &CDCCreateTaskOptions{NoFull: true}
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().SnapshotTS().Return(snapshot)
	opts.setNoFullStartTS(txnOp)
	require.Equal(t, snapshot.DebugString(), opts.StartTs)

	// An explicit StartTs remains the caller's activation boundary.
	opts.StartTs = "2026-09-01T00:00:00Z"
	opts.setNoFullStartTS(txnOp)
	require.Equal(t, "2026-09-01T00:00:00Z", opts.StartTs)

	noSnapshot := &CDCCreateTaskOptions{NoFull: true}
	noSnapshot.setNoFullStartTS(nil)
	require.Empty(t, noSnapshot.StartTs)

	zeroTxnOp := mock_frontend.NewMockTxnOperator(ctrl)
	zeroTxnOp.EXPECT().SnapshotTS().Return(timestamp.Timestamp{})
	noSnapshot.setNoFullStartTS(zeroTxnOp)
	require.Empty(t, noSnapshot.StartTs)
}

func TestCDCCreateTaskOptionsSourcePatternCode(t *testing.T) {

	patternOpts := fmt.Sprintf(
		`{"%s":"%s"}`,
		cdc.CDCTaskExtraOptions_SourcePatternProtocol,
		cdc.CDCSourcePatternProtocolV1,
	)
	noFullPattern := (&CDCCreateTaskOptions{
		TaskId: "no-full-pattern", NoFull: true, ExtraOpts: patternOpts,
	}).BuildTaskMetadata()
	require.Equal(t, task.TaskCode_InitCdcSourcePatternV1, noFullPattern.Executor)
	combined := fmt.Sprintf(`{"%s":"%s","%s":"%s"}`,
		cdc.CDCTaskExtraOptions_SourcePatternProtocol, cdc.CDCSourcePatternProtocolV1,
		cdc.CDCTaskExtraOptions_InitialSnapshotProtocol, cdc.CDCInitialSnapshotProtocolNoFullHLC)
	require.Equal(t, task.TaskCode_InitCdcSourcePatternV1, (&CDCCreateTaskOptions{
		TaskId: "no-full-pattern-lossless", NoFull: true, ExtraOpts: combined,
	}).BuildTaskMetadata().Executor)
}

func TestRegisterCdcExecutor(t *testing.T) {
	type args struct {
		logger       *zap.Logger
		ts           *testTaskService
		ieFactory    func() ie.InternalExecutor
		attachToTask func(context.Context, uint64, taskservice.ActiveRoutine) error
		cnUUID       string
		fileService  fileservice.FileService
		cnTxnClient  client.TxnClient
		cnEngine     engine.Engine
		cnEngMp      *mpool.MPool
		dTask        *task.DaemonTask
		curDTaskId   int
	}

	cdc.AesKey = "test-aes-key-not-use-it-in-cloud"
	defer func() { cdc.AesKey = "" }()

	cdc.EnableConsoleSink = true
	defer func() {
		cdc.EnableConsoleSink = false
	}()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ctx := context.Background()

	sinkUri, err := cdc.JsonEncode(&cdc.UriInfo{
		User: "root",
		Ip:   "127.0.0.1",
		Port: 3306,
	})
	assert.NoError(t, err)
	pwd, err := cdc.AesCFBEncode([]byte("111"))
	assert.NoError(t, err)
	tables, err := cdc.JsonEncode(cdc.PatternTuples{ //tables
		Pts: []*cdc.PatternTuple{
			{
				Source: cdc.PatternTable{
					Database: "db1",
					Table:    "t1",
				},
			},
		},
	})
	assert.NoError(t, err)
	filters, err := cdc.JsonEncode(cdc.PatternTuples{})
	assert.NoError(t, err)

	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	/////////mock sql result
	sql1 := `SELECT sink_uri, sink_type, sink_password, tables, filters, start_ts, end_ts, no_full, additional_config FROM mo_catalog.mo_cdc_task WHERE account_id = 0 AND task_id = "00000000-0000-0000-0000-000000000000"`
	mock.ExpectQuery(sql1).WillReturnRows(sqlmock.NewRows(
		[]string{
			"sink_uri",
			"sink_type",
			"sink_password",
			"tables",
			"filters",
			"start_ts",
			"end_ts",
			"no_full",
			"additional_config",
		},
	).AddRow(
		sinkUri,
		cdc.CDCSinkType_Console,
		pwd,
		tables,
		filters,
		"2026-09-16T00:00:00Z",
		"",
		true,
		fmt.Sprintf("{\"%s\":%v,\"%s\":\"%s\",\"%s\":%v,\"%s\":\"%s\",\"%s\":\"%s\"}",
			cdc.CDCTaskExtraOptions_InitSnapshotSplitTxn, cdc.CDCDefaultTaskExtra_InitSnapshotSplitTxn,
			cdc.CDCTaskExtraOptions_SendSqlTimeout, cdc.CDCDefaultSendSqlTimeout,
			cdc.CDCTaskExtraOptions_MaxSqlLength, cdc.CDCDefaultTaskExtra_MaxSQLLen,
			cdc.CDCTaskExtraOptions_InitialSnapshotProtocol, cdc.CDCInitialSnapshotProtocolNoFullHLC,
			cdc.CDCTaskExtraOptions_GenerationProtocol, cdc.CDCGenerationAwareProtocolV2,
		),
	))
	mock.ExpectQuery("SELECT pending_source_table_id, target_identity FROM mo_catalog.mo_cdc_watermark LIMIT 0").
		WillReturnRows(sqlmock.NewRows([]string{"pending_source_table_id", "target_identity"}))

	sql7 := "UPDATE `mo_catalog`.`mo_cdc_task` SET state = 'running', err_msg = '' WHERE 1=1 AND account_id = 0 AND task_id = '00000000-0000-0000-0000-000000000000' AND state = 'running'"
	mock.ExpectExec(sql7).WillReturnResult(sqlmock.NewResult(1, 1))

	genSqlIdx := func(sql string) int {
		mSql1, err := regexp.MatchString(sql1, sql)
		assert.NoError(t, err)

		if mSql1 {
			return mSqlIdx1
		}
		return -1
	}

	///////////mock engine
	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	eng.EXPECT().Hints().Return(engine.Hints{
		CommitOrRollbackTimeout: time.Second,
	}).AnyTimes()
	eng.EXPECT().LatestLogtailAppliedTime().Return(timestamp.Timestamp{}).AnyTimes()

	txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
	txnOperator.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
	eng.EXPECT().Database(ctx, gomock.Any(), txnOperator).Return(nil, nil).AnyTimes()

	txnOperator.EXPECT().Commit(gomock.Any()).Return(nil).AnyTimes()
	txnOperator.EXPECT().Rollback(gomock.Any()).Return(nil).AnyTimes()
	txnOperator.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
	txnOperator.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), gomock.Any()).Return(uint64(1), nil).AnyTimes()
	txnOperator.EXPECT().ExitRunSqlWithToken(gomock.Any()).Return().AnyTimes()
	txnOperator.EXPECT().SnapshotTS().Return(timestamp.Timestamp{}).AnyTimes()

	txnClient := mock_frontend.NewMockTxnClient(ctrl)
	txnClient.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).Return(txnOperator, nil).AnyTimes()

	tIEFactory1 := func() ie.InternalExecutor {
		return &testIE{
			db:     db,
			genIdx: genSqlIdx,
		}
	}

	attacher := func(ctx context.Context, tid uint64, ar taskservice.ActiveRoutine) error {
		if exec, ok := ar.(*CDCTaskExecutor); ok {
			exec.holdCh <- 1
		}
		return nil
	}

	ts := &testTaskService{
		db: db,
		dTask: []task.DaemonTask{
			{
				Details: &task.Details{
					Details: &task.Details_CreateCdc{
						CreateCdc: &task.CreateCdcDetails{
							TaskId:   "00000000-0000-0000-0000-000000000000",
							TaskName: "task1",
							Accounts: []*task.Account{
								{
									Id:   uint64(sysAccountID),
									Name: sysAccountName,
								},
							},
						},
					},
				},
			},
		},
	}

	mp, err := mpool.NewMPool("cdc", 0, mpool.NoFixed)
	assert.NoError(t, err)
	defer mpool.DeleteMPool(mp)

	tests := []struct {
		name string
		args args
		want func(ctx context.Context, task task.Task) error
	}{
		{
			name: "t1",
			args: args{
				ts:           ts,
				dTask:        &task.DaemonTask{},
				ieFactory:    tIEFactory1,
				attachToTask: attacher,
				cnEngine:     eng,
				cnEngMp:      mp,
				cnTxnClient:  txnClient,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.args.ts.curDTaskId = tt.args.curDTaskId
			rt := runtime.NewRuntime(0, tt.args.cnUUID, zap.NewNop())
			rt.SetGlobalVariables(runtime.CDCTableDetector, createMockTableDetector())
			updater := cdc.InitCDCWatermarkUpdater(rt, tt.args.ieFactory())
			t.Cleanup(updater.Stop)
			fun := CDCTaskExecutorFactory(
				rt,
				tt.args.logger,
				tt.args.ieFactory,
				tt.args.attachToTask,
				tt.args.cnUUID,
				tt.args.ts,
				tt.args.fileService,
				tt.args.cnTxnClient,
				tt.args.cnEngine,
			)
			ctx2, cancel := context.WithTimeout(ctx, time.Second*3)
			defer cancel()
			err = fun(ctx2, tt.args.dTask)
			assert.NoErrorf(t, err, "RegisterCdcExecutor(%v, %v, %v, %v, %v, %v, %v, %v, %v)",
				tt.args.logger,
				tt.args.ts,
				tt.args.ieFactory,
				tt.args.attachToTask,
				tt.args.cnUUID,
				tt.args.fileService,
				tt.args.cnTxnClient,
				tt.args.cnEngine,
				tt.args.cnEngMp)
		})
	}

}

func TestCDCFactoryRejectsSupersededClaim(t *testing.T) {
	claim := task.DaemonTask{ID: 1, TaskRunner: "cn1", LastRun: time.Now()}
	for _, change := range []string{"generation", "owner", "wrong-local-CN"} {
		t.Run(change, func(t *testing.T) {
			current := claim
			cn := "cn1"
			switch change {
			case "generation":
				current.LastRun = current.LastRun.Add(time.Microsecond)
			case "owner":
				current.TaskRunner = "cn2"
			case "wrong-local-CN":
				cn = "cn2"
			}
			ts := &testTaskService{dTask: []task.DaemonTask{current}}
			factory := CDCTaskExecutorFactory(nil, nil, func() ie.InternalExecutor {
				t.Fatal("obsolete factory must not initialize resources")
				return nil
			}, func(context.Context, uint64, taskservice.ActiveRoutine) error {
				t.Fatal("obsolete factory must not attach")
				return nil
			}, cn, ts, nil, nil, nil)
			err := factory(context.Background(), &claim)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidTask))
		})
	}
}

func Test_updateCdcTask_cancel(t *testing.T) {
	type args struct {
		ctx          context.Context
		targetStatus task.TaskStatus
		taskKeyMap   map[taskservice.CDCTaskKey]struct{}
		tx           taskservice.SqlExecutor
		accountId    uint64
		taskName     string
	}

	db, mock, err := sqlmock.New()
	assert.NoError(t, err)

	sql7 := "SELECT task_id FROM `mo_catalog`.`mo_cdc_task` WHERE 1=1 AND account_id = 0 AND task_name = 'task1'"

	mock.ExpectQuery(sql7).WillReturnRows(
		sqlmock.NewRows([]string{"task_id"}).AddRow("taskID-1"))

	sql8 := "DELETE FROM `mo_catalog`.`mo_cdc_task` WHERE 1=1 AND account_id = 0 AND task_name = 'task1'"
	mock.ExpectExec(sql8).WillReturnResult(sqlmock.NewResult(1, 1))

	sql9 := "DELETE FROM `mo_catalog`.`mo_cdc_watermark` WHERE account_id = 0 AND task_id = 'taskID-1'"
	mock.ExpectExec(sql9).WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectExec("DELETE FROM `mo_catalog`.`mo_cdc_snapshot` WHERE account_id = 0 AND task_id = 'taskID-1'").WillReturnResult(sqlmock.NewResult(0, 0))

	genSqlIdx := func(sql string) int {
		mSql7, err := regexp.MatchString(sql7, sql)
		assert.NoError(t, err)

		mSql8, err := regexp.MatchString(sql8, sql)
		assert.NoError(t, err)

		if mSql7 {
			return mSqlIdx7
		} else if mSql8 {
			return mSqlIdx8
		}
		return -1
	}

	tx := &testSqlExecutor{
		db:     db,
		genIdx: genSqlIdx,
	}

	tests := []struct {
		name    string
		args    args
		want    int
		wantErr assert.ErrorAssertionFunc
	}{
		{
			name: "t1",
			args: args{
				ctx:          context.Background(),
				targetStatus: task.TaskStatus_CancelRequested,
				taskKeyMap:   map[taskservice.CDCTaskKey]struct{}{},
				tx:           tx,
				accountId:    sysAccountID,
				taskName:     "task1",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := onPreUpdateCDCTasks(tt.args.ctx, tt.args.targetStatus, tt.args.taskKeyMap, tt.args.tx, tt.args.accountId, tt.args.taskName, false)
			assert.NoError(t, err, "updateCdcTask(%v, %v, %v, %v, %v, %v)", tt.args.ctx, tt.args.targetStatus, tt.args.taskKeyMap, tt.args.tx, tt.args.accountId, tt.args.taskName)
		})
	}
}

func Test_updateCdcTask_pause(t *testing.T) {
	type args struct {
		ctx          context.Context
		targetStatus task.TaskStatus
		taskKeyMap   map[taskservice.CDCTaskKey]struct{}
		tx           taskservice.SqlExecutor
		accountId    uint64
		taskName     string
	}

	db, mock, err := sqlmock.New()
	assert.NoError(t, err)

	sql10 := "SELECT task_id FROM `mo_catalog`.`mo_cdc_task` WHERE 1=1 AND account_id = 0 AND task_name = 'task1'"
	mock.ExpectQuery(sql10).WillReturnRows(
		sqlmock.NewRows([]string{"task_id"}).AddRow("taskID-1"))

	sql11 := "UPDATE `mo_catalog`.`mo_cdc_task` SET state = .* WHERE 1=1 AND account_id = 0 AND task_name = 'task1'"
	mock.ExpectPrepare(sql11)

	sql12 := "UPDATE `mo_catalog`.`mo_cdc_task` SET state = .* WHERE 1=1 AND account_id = 0 AND task_name = 'task1'"
	mock.ExpectExec(sql12).WithArgs("pausing").WillReturnResult(sqlmock.NewResult(1, 1))

	sql13 := "DELETE FROM `mo_catalog`.`mo_cdc_task` WHERE 1=1 AND account_id = 0 AND task_name = 'task1'"
	mock.ExpectExec(sql13).WillReturnResult(sqlmock.NewResult(1, 1))

	sql14 := "DELETE FROM `mo_catalog`.`mo_cdc_watermark` WHERE account_id = 0 AND task_id = 'taskID-1'"
	mock.ExpectExec(sql14).WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectExec("DELETE FROM `mo_catalog`.`mo_cdc_snapshot` WHERE account_id = 0 AND task_id = 'taskID-1'").WillReturnResult(sqlmock.NewResult(0, 0))

	genSqlIdx := func(sql string) int {
		mSql10, err := regexp.MatchString(sql10, sql)
		assert.NoError(t, err)
		mSql11, err := regexp.MatchString(sql11, sql)
		assert.NoError(t, err)
		mSql12, err := regexp.MatchString(sql12, sql)
		assert.NoError(t, err)
		mSql13, err := regexp.MatchString(sql13, sql)
		assert.NoError(t, err)

		if mSql10 {
			return mSqlIdx10
		} else if mSql11 {
			return mSqlIdx11
		} else if mSql12 {
			return mSqlIdx12
		} else if mSql13 {
			return mSqlIdx13
		}

		return -1
	}

	tx := &testSqlExecutor{
		db:     db,
		genIdx: genSqlIdx,
	}

	tests := []struct {
		name    string
		args    args
		want    int
		wantErr assert.ErrorAssertionFunc
	}{
		{
			name: "t1",
			args: args{
				ctx:          context.Background(),
				targetStatus: task.TaskStatus_PauseRequested,
				taskKeyMap:   map[taskservice.CDCTaskKey]struct{}{},
				tx:           tx,
				accountId:    sysAccountID,
				taskName:     "task1",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := onPreUpdateCDCTasks(tt.args.ctx, tt.args.targetStatus, tt.args.taskKeyMap, tt.args.tx, tt.args.accountId, tt.args.taskName, false)
			assert.NoError(t, err, "updateCdcTask(%v, %v, %v, %v, %v, %v)", tt.args.ctx, tt.args.targetStatus, tt.args.taskKeyMap, tt.args.tx, tt.args.accountId, tt.args.taskName)
		})
	}
}

func Test_updateCdcTask_restart(t *testing.T) {
	type args struct {
		ctx          context.Context
		targetStatus task.TaskStatus
		taskKeyMap   map[taskservice.CDCTaskKey]struct{}
		tx           taskservice.SqlExecutor
		accountId    uint64
		taskName     string
	}

	db, mock, err := sqlmock.New()
	assert.NoError(t, err)

	sql15 := "SELECT task_id FROM `mo_catalog`.`mo_cdc_task` WHERE 1=1 AND account_id = 0 AND task_name = 'task1'"
	mock.ExpectQuery(sql15).WillReturnRows(
		sqlmock.NewRows([]string{"task_id"}).AddRow("taskID-1"))
	sql16 := "UPDATE `mo_catalog`.`mo_cdc_task` SET state = .* WHERE 1=1 AND account_id = 0 AND task_name = 'task1'"
	mock.ExpectPrepare(sql16)
	mock.ExpectExec(sql16).WithArgs(cdc.CDCState_Restarting).WillReturnResult(sqlmock.NewResult(1, 1))

	genSqlIdx := func(sql string) int {
		mSql15, err := regexp.MatchString(sql15, sql)
		assert.NoError(t, err)

		if mSql15 {
			return mSqlIdx15
		}

		return -1
	}

	tx := &testSqlExecutor{
		db:     db,
		genIdx: genSqlIdx,
	}

	tests := []struct {
		name    string
		args    args
		want    int
		wantErr assert.ErrorAssertionFunc
	}{
		{
			name: "t1",
			args: args{
				ctx:          context.Background(),
				targetStatus: task.TaskStatus_RestartRequested,
				taskKeyMap:   map[taskservice.CDCTaskKey]struct{}{},
				tx:           tx,
				accountId:    sysAccountID,
				taskName:     "task1",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := onPreUpdateCDCTasks(tt.args.ctx, tt.args.targetStatus, tt.args.taskKeyMap, tt.args.tx, tt.args.accountId, tt.args.taskName, false)
			assert.NoError(t, err, "updateCdcTask(%v, %v, %v, %v, %v, %v)", tt.args.ctx, tt.args.targetStatus, tt.args.taskKeyMap, tt.args.tx, tt.args.accountId, tt.args.taskName)
			assert.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func Test_updateCdcTask_resume(t *testing.T) {
	type args struct {
		ctx          context.Context
		targetStatus task.TaskStatus
		taskKeyMap   map[taskservice.CDCTaskKey]struct{}
		tx           taskservice.SqlExecutor
		accountId    uint64
		taskName     string
	}

	db, mock, err := sqlmock.New()
	assert.NoError(t, err)

	sql20 := "SELECT task_id FROM `mo_catalog`.`mo_cdc_task` WHERE 1=1 AND account_id = 0 AND task_name = 'task1'"
	mock.ExpectQuery(sql20).WillReturnRows(
		sqlmock.NewRows([]string{"task_id"}).AddRow("taskID-1"))

	sql21 := "UPDATE `mo_catalog`.`mo_cdc_task` SET state = .* WHERE 1=1 AND account_id = 0 AND task_name = 'task1' AND state <> .*"
	mock.ExpectPrepare(sql21)

	sql22 := "UPDATE `mo_catalog`.`mo_cdc_task` SET state = .* WHERE 1=1 AND account_id = 0 AND task_name = 'task1' AND state <> .*"
	mock.ExpectExec(sql22).
		WithArgs(cdc.CDCState_Running, cdc.CDCState_Failed).
		WillReturnResult(sqlmock.NewResult(0, 0))

	genSqlIdx := func(sql string) int {
		mSql20, err := regexp.MatchString(sql20, sql)
		assert.NoError(t, err)
		mSql21, err := regexp.MatchString(sql21, sql)
		assert.NoError(t, err)
		mSql22, err := regexp.MatchString(sql22, sql)
		assert.NoError(t, err)
		if mSql20 {
			return mSqlIdx20
		} else if mSql21 {
			return mSqlIdx21
		} else if mSql22 {
			return mSqlIdx22
		}

		return -1
	}

	tx := &testSqlExecutor{
		db:     db,
		genIdx: genSqlIdx,
	}

	tests := []struct {
		name    string
		args    args
		want    int
		wantErr assert.ErrorAssertionFunc
	}{
		{
			name: "t1",
			args: args{
				ctx:          context.Background(),
				targetStatus: task.TaskStatus_ResumeRequested,
				taskKeyMap:   map[taskservice.CDCTaskKey]struct{}{},
				tx:           tx,
				accountId:    sysAccountID,
				taskName:     "task1",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			affected, err := onPreUpdateCDCTasks(tt.args.ctx, tt.args.targetStatus, tt.args.taskKeyMap, tt.args.tx, tt.args.accountId, tt.args.taskName, false)
			assert.NoError(t, err, "updateCdcTask(%v, %v, %v, %v, %v, %v)", tt.args.ctx, tt.args.targetStatus, tt.args.taskKeyMap, tt.args.tx, tt.args.accountId, tt.args.taskName)
			assert.Equal(t, 1, affected, "the failed catalog row must remain unchanged while the daemon request is admitted")
			assert.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func Test_updateCdc_cancel(t *testing.T) {
	type args struct {
		ctx context.Context
		ses *Session
		st  tree.Statement
	}

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ses := newTestSession(t, ctrl)
	defer ses.Close()

	drop := &tree.DropCDC{
		Option: &tree.AllOrNotCDC{
			TaskName: "task1",
		},
	}

	ses.GetTxnCompileCtx().execCtx = &ExecCtx{
		reqCtx: context.Background(),
		stmt:   drop,
	}

	db, mock, err := sqlmock.New()
	assert.NoError(t, err)

	//////////////////mock result
	sql25 := "SELECT task_id FROM `mo_catalog`.`mo_cdc_task` WHERE 1=1 AND account_id = 0 AND task_name = 'task1'"
	mock.ExpectQuery(sql25).WillReturnRows(sqlmock.NewRows([]string{"task_id"}).AddRow("taskID-1"))

	sql26 := "DELETE FROM `mo_catalog`.`mo_cdc_task` WHERE 1=1 AND account_id = 0 AND task_name = 'task1'"
	mock.ExpectExec(sql26).WillReturnResult(sqlmock.NewResult(1, 1))

	sql27 := "DELETE FROM `mo_catalog`.`mo_cdc_watermark` WHERE account_id = 0 AND task_id = 'taskID-1'"
	mock.ExpectExec(sql27).WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectExec("DELETE FROM `mo_catalog`.`mo_cdc_snapshot` WHERE account_id = 0 AND task_id = 'taskID-1'").WillReturnResult(sqlmock.NewResult(0, 0))

	genSqlIdx := func(sql string) int {
		mSql25, err := regexp.MatchString(sql25, sql)
		assert.NoError(t, err)

		mSql26, err := regexp.MatchString(sql26, sql)
		assert.NoError(t, err)

		if mSql25 {
			return mSqlIdx25
		} else if mSql26 {
			return mSqlIdx26
		}
		return -1
	}
	//////////////////

	pu := config.ParameterUnit{}

	taskKeyMap := make(map[taskservice.CDCTaskKey]struct{})
	taskKeyMap[taskservice.CDCTaskKey{
		AccountId: sysAccountID,
		TaskId:    "taskID-1",
	}] = struct{}{}

	pu.TaskService = &testTaskService{
		db:         db,
		taskKeyMap: taskKeyMap,
		sqlExec: &testSqlExecutor{
			db:     db,
			genIdx: genSqlIdx,
		},
	}

	setPu("", &pu)

	tests := []struct {
		name    string
		args    args
		wantErr assert.ErrorAssertionFunc
	}{
		{
			name: "t1",
			args: args{
				ctx: ses.GetTxnCompileCtx().execCtx.reqCtx,
				ses: ses,
				st:  drop,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err = execInFrontend(tt.args.ses, tt.args.ses.GetTxnCompileCtx().execCtx)
			assert.NoError(t, err, fmt.Sprintf("updateCdc(%v, %v, %v)", tt.args.ctx, tt.args.ses, tt.args.st))
		})
	}
}

func Test_updateCdc_cancelIfExistsIgnoresMissingTask(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer db.Close()

	sqlSelectTask := "SELECT task_id FROM `mo_catalog`.`mo_cdc_task` WHERE 1=1 AND account_id = 0 AND task_name = 'missing_task'"
	mock.ExpectQuery(sqlSelectTask).WillReturnRows(sqlmock.NewRows([]string{"task_id"}))

	sqlDeleteTask := "DELETE FROM `mo_catalog`.`mo_cdc_task` WHERE 1=1 AND account_id = 0 AND task_name = 'missing_task'"
	mock.ExpectExec(sqlDeleteTask).WillReturnResult(sqlmock.NewResult(0, 0))

	tx := &testSqlExecutor{db: db}
	_, err = onPreUpdateCDCTasks(
		context.Background(),
		task.TaskStatus_CancelRequested,
		map[taskservice.CDCTaskKey]struct{}{},
		tx,
		sysAccountID,
		"missing_task",
		true,
	)
	assert.NoError(t, err)
	assert.NoError(t, mock.ExpectationsWereMet())
}

func Test_updateCdc_cancel_all(t *testing.T) {
	type args struct {
		ctx context.Context
		ses *Session
		st  tree.Statement
	}

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ses := newTestSession(t, ctrl)
	defer ses.Close()

	ses.GetTxnCompileCtx().execCtx = &ExecCtx{
		reqCtx: context.Background(),
	}

	db, mock, err := sqlmock.New()
	assert.NoError(t, err)

	//////////////////mock result
	sql28 := "SELECT task_id FROM `mo_catalog`.`mo_cdc_task` WHERE 1=1 AND account_id = 0"
	mock.ExpectQuery(sql28).WillReturnRows(sqlmock.NewRows([]string{"task_id"}).AddRow("taskID-1"))

	sql29 := "DELETE FROM `mo_catalog`.`mo_cdc_task` WHERE 1=1 AND account_id = 0"
	mock.ExpectExec(sql29).WillReturnResult(sqlmock.NewResult(1, 1))

	sql30 := "DELETE FROM `mo_catalog`.`mo_cdc_watermark` WHERE account_id = 0 AND task_id = 'taskID-1'"
	mock.ExpectExec(sql30).WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectExec("DELETE FROM `mo_catalog`.`mo_cdc_snapshot` WHERE account_id = 0 AND task_id = 'taskID-1'").WillReturnResult(sqlmock.NewResult(0, 0))

	genSqlIdx := func(sql string) int {
		mSql28, err := regexp.MatchString(sql28, sql)
		assert.NoError(t, err)

		mSql29, err := regexp.MatchString(sql29, sql)
		assert.NoError(t, err)

		if mSql28 {
			return mSqlIdx28
		} else if mSql29 {
			return mSqlIdx29
		}
		return -1
	}
	//////////////////

	pu := config.ParameterUnit{}

	taskKeyMap := make(map[taskservice.CDCTaskKey]struct{})
	taskKeyMap[taskservice.CDCTaskKey{
		AccountId: sysAccountID,
		TaskId:    "taskID-1",
	}] = struct{}{}

	pu.TaskService = &testTaskService{
		db:         db,
		taskKeyMap: taskKeyMap,
		sqlExec: &testSqlExecutor{
			db:     db,
			genIdx: genSqlIdx,
		},
	}

	setPu("", &pu)

	tests := []struct {
		name    string
		args    args
		wantErr assert.ErrorAssertionFunc
	}{
		{
			name: "t1",
			args: args{
				ctx: ses.GetTxnCompileCtx().execCtx.reqCtx,
				ses: ses,
				st: &tree.DropCDC{
					Option: &tree.AllOrNotCDC{
						All: true,
					},
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err = handleUpdateCDCTaskRequest(tt.args.ctx, tt.args.ses, tt.args.st)
			assert.NoError(t, err, fmt.Sprintf("updateCdc(%v, %v, %v)", tt.args.ctx, tt.args.ses, tt.args.st))
		})
	}
}

func Test_updateCdc_pause(t *testing.T) {
	type args struct {
		ctx context.Context
		ses *Session
		st  tree.Statement
	}

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ses := newTestSession(t, ctrl)
	defer ses.Close()

	pause := &tree.PauseCDC{
		Option: &tree.AllOrNotCDC{
			TaskName: "task1",
		},
	}

	ses.GetTxnCompileCtx().execCtx = &ExecCtx{
		reqCtx: context.Background(),
		stmt:   pause,
	}

	db, mock, err := sqlmock.New()
	assert.NoError(t, err)

	//////////////////mock result
	sql30 := "SELECT task_id FROM `mo_catalog`.`mo_cdc_task` WHERE 1=1 AND account_id = 0 AND task_name = 'task1'"
	mock.ExpectQuery(sql30).WillReturnRows(sqlmock.NewRows([]string{"task_id"}).AddRow("taskID-1"))

	sql33 := "UPDATE `mo_catalog`.`mo_cdc_task` SET state = .* WHERE 1=1 AND account_id = 0 AND task_name = 'task1'"
	mock.ExpectPrepare(sql33)

	sql34 := "UPDATE `mo_catalog`.`mo_cdc_task` SET state = .* WHERE 1=1 AND account_id = 0 AND task_name = 'task1'"
	mock.ExpectExec(sql34).WillReturnResult(sqlmock.NewResult(1, 1))

	sql31 := "DELETE FROM `mo_catalog`.`mo_cdc_task` WHERE 1=1 AND account_id = 0 AND task_name = 'task1'"
	mock.ExpectExec(sql31).WillReturnResult(sqlmock.NewResult(1, 1))

	sql32 := "DELETE FROM `mo_catalog`.`mo_cdc_watermark` WHERE account_id = 0 AND task_id = 'taskID-1'"
	mock.ExpectExec(sql32).WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectExec("DELETE FROM `mo_catalog`.`mo_cdc_snapshot` WHERE account_id = 0 AND task_id = 'taskID-1'").WillReturnResult(sqlmock.NewResult(0, 0))

	genSqlIdx := func(sql string) int {
		mSql30, err := regexp.MatchString(sql30, sql)
		assert.NoError(t, err)

		mSql31, err := regexp.MatchString(sql31, sql)
		assert.NoError(t, err)

		if mSql30 {
			return mSqlIdx30
		} else if mSql31 {
			return mSqlIdx31
		}
		return -1
	}
	//////////////////

	pu := config.ParameterUnit{}

	taskKeyMap := make(map[taskservice.CDCTaskKey]struct{})
	taskKeyMap[taskservice.CDCTaskKey{
		AccountId: sysAccountID,
		TaskId:    "taskID-1",
	}] = struct{}{}

	pu.TaskService = &testTaskService{
		db:         db,
		taskKeyMap: taskKeyMap,
		sqlExec: &testSqlExecutor{
			db:     db,
			genIdx: genSqlIdx,
		},
	}

	setPu("", &pu)

	tests := []struct {
		name    string
		args    args
		wantErr assert.ErrorAssertionFunc
	}{
		{
			name: "t1",
			args: args{
				ctx: ses.GetTxnCompileCtx().execCtx.reqCtx,
				ses: ses,
				st:  pause,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err = execInFrontend(tt.args.ses, tt.args.ses.GetTxnCompileCtx().execCtx)
			assert.NoError(t, err, fmt.Sprintf("updateCdc(%v, %v, %v)", tt.args.ctx, tt.args.ses, tt.args.st))
		})
	}
}

func Test_updateCdc_pause_all(t *testing.T) {
	type args struct {
		ctx context.Context
		ses *Session
		st  tree.Statement
	}

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ses := newTestSession(t, ctrl)
	defer ses.Close()

	ses.GetTxnCompileCtx().execCtx = &ExecCtx{
		reqCtx: context.Background(),
	}

	db, mock, err := sqlmock.New()
	assert.NoError(t, err)

	//////////////////mock result
	sql35 := "SELECT task_id FROM `mo_catalog`.`mo_cdc_task` WHERE 1=1 AND account_id = 0"
	mock.ExpectQuery(sql35).WillReturnRows(sqlmock.NewRows([]string{"task_id"}).AddRow("taskID-1"))

	sql36 := "UPDATE `mo_catalog`.`mo_cdc_task` SET state = .* WHERE 1=1 AND account_id = 0"
	mock.ExpectPrepare(sql36)

	sql37 := "UPDATE `mo_catalog`.`mo_cdc_task` SET state = .* WHERE 1=1 AND account_id = 0"
	mock.ExpectExec(sql37).WillReturnResult(sqlmock.NewResult(1, 1))

	sql38 := "DELETE FROM `mo_catalog`.`mo_cdc_task` WHERE 1=1 AND account_id = 0"
	mock.ExpectExec(sql38).WillReturnResult(sqlmock.NewResult(1, 1))

	sql39 := "DELETE FROM `mo_catalog`.`mo_cdc_watermark` WHERE account_id = 0 AND task_id = 'taskID-1'"
	mock.ExpectExec(sql39).WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectExec("DELETE FROM `mo_catalog`.`mo_cdc_snapshot` WHERE account_id = 0 AND task_id = 'taskID-1'").WillReturnResult(sqlmock.NewResult(0, 0))

	genSqlIdx := func(sql string) int {
		mSql35, err := regexp.MatchString(sql35, sql)
		assert.NoError(t, err)

		mSql38, err := regexp.MatchString(sql38, sql)
		assert.NoError(t, err)

		if mSql35 {
			return mSqlIdx35
		} else if mSql38 {
			return mSqlIdx38
		}
		return -1
	}
	//////////////////

	pu := config.ParameterUnit{}

	taskKeyMap := make(map[taskservice.CDCTaskKey]struct{})
	taskKeyMap[taskservice.CDCTaskKey{
		AccountId: sysAccountID,
		TaskId:    "taskID-1",
	}] = struct{}{}

	pu.TaskService = &testTaskService{
		db:         db,
		taskKeyMap: taskKeyMap,
		sqlExec: &testSqlExecutor{
			db:     db,
			genIdx: genSqlIdx,
		},
	}

	setPu("", &pu)

	tests := []struct {
		name    string
		args    args
		wantErr assert.ErrorAssertionFunc
	}{
		{
			name: "t1",
			args: args{
				ctx: ses.GetTxnCompileCtx().execCtx.reqCtx,
				ses: ses,
				st: &tree.PauseCDC{
					Option: &tree.AllOrNotCDC{
						All: true,
					},
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err = handleUpdateCDCTaskRequest(tt.args.ctx, tt.args.ses, tt.args.st)
			assert.NoError(t, err, fmt.Sprintf("updateCdc(%v, %v, %v)", tt.args.ctx, tt.args.ses, tt.args.st))
		})
	}
}

func Test_updateCdc_restart(t *testing.T) {
	type args struct {
		ctx context.Context
		ses *Session
		st  tree.Statement
	}

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ses := newTestSession(t, ctrl)
	defer ses.Close()

	restart := &tree.RestartCDC{
		TaskName: "task1",
	}

	ses.GetTxnCompileCtx().execCtx = &ExecCtx{
		reqCtx: context.Background(),
		stmt:   restart,
	}

	db, mock, err := sqlmock.New()
	assert.NoError(t, err)

	//////////////////mock result
	sql40 := "SELECT task_id FROM `mo_catalog`.`mo_cdc_task` WHERE 1=1 AND account_id = 0 AND task_name = 'task1'"
	mock.ExpectQuery(sql40).WillReturnRows(sqlmock.NewRows([]string{"task_id"}).AddRow("taskID-1"))

	sql41 := "UPDATE `mo_catalog`.`mo_cdc_task` SET state = .* WHERE 1=1 AND account_id = 0 AND task_name = 'task1'"
	mock.ExpectPrepare(sql41)

	sql42 := "UPDATE `mo_catalog`.`mo_cdc_task` SET state = .* WHERE 1=1 AND account_id = 0 AND task_name = 'task1'"
	mock.ExpectExec(sql42).WillReturnResult(sqlmock.NewResult(1, 1))

	sql44 := "DELETE FROM `mo_catalog`.`mo_cdc_watermark` WHERE account_id = 0 AND task_id = 'taskID-1'"
	mock.ExpectExec(sql44).WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectExec("DELETE FROM `mo_catalog`.`mo_cdc_snapshot` WHERE account_id = 0 AND task_id = 'taskID-1'").WillReturnResult(sqlmock.NewResult(0, 0))

	sql43 := "DELETE FROM `mo_catalog`.`mo_cdc_task` WHERE 1=1 AND account_id = 0 AND task_name = 'task1'"
	mock.ExpectExec(sql43).WillReturnResult(sqlmock.NewResult(1, 1))

	genSqlIdx := func(sql string) int {
		mSql40, err := regexp.MatchString(sql40, sql)
		assert.NoError(t, err)

		mSql43, err := regexp.MatchString(sql43, sql)
		assert.NoError(t, err)

		if mSql40 {
			return mSqlIdx30
		} else if mSql43 {
			return mSqlIdx31
		}
		return -1
	}
	//////////////////

	pu := config.ParameterUnit{}

	taskKeyMap := make(map[taskservice.CDCTaskKey]struct{})
	taskKeyMap[taskservice.CDCTaskKey{
		AccountId: sysAccountID,
		TaskId:    "taskID-1",
	}] = struct{}{}

	pu.TaskService = &testTaskService{
		db:         db,
		taskKeyMap: taskKeyMap,
		sqlExec: &testSqlExecutor{
			db:     db,
			genIdx: genSqlIdx,
		},
	}

	setPu("", &pu)

	tests := []struct {
		name    string
		args    args
		wantErr assert.ErrorAssertionFunc
	}{
		{
			name: "t1",
			args: args{
				ctx: ses.GetTxnCompileCtx().execCtx.reqCtx,
				ses: ses,
				st:  restart,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err = execInFrontend(tt.args.ses, tt.args.ses.GetTxnCompileCtx().execCtx)
			assert.NoError(t, err, fmt.Sprintf("updateCdc(%v, %v, %v)", tt.args.ctx, tt.args.ses, tt.args.st))
		})
	}
}

func Test_updateCdc_resume(t *testing.T) {
	type args struct {
		ctx context.Context
		ses *Session
		st  tree.Statement
	}

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ses := newTestSession(t, ctrl)
	defer ses.Close()

	resume := &tree.ResumeCDC{
		TaskName: "task1",
	}

	ses.GetTxnCompileCtx().execCtx = &ExecCtx{
		reqCtx: context.Background(),
		stmt:   resume,
	}

	db, mock, err := sqlmock.New()
	assert.NoError(t, err)

	//////////////////mock result
	sql45 := "SELECT task_id FROM `mo_catalog`.`mo_cdc_task` WHERE 1=1 AND account_id = 0 AND task_name = 'task1'"
	mock.ExpectQuery(sql45).WillReturnRows(sqlmock.NewRows([]string{"task_id"}).AddRow("taskID-1"))

	sql46 := "UPDATE `mo_catalog`.`mo_cdc_task` SET state = .* WHERE 1=1 AND account_id = 0 AND task_name = 'task1'"
	mock.ExpectPrepare(sql46)

	sql47 := "UPDATE `mo_catalog`.`mo_cdc_task` SET state = .* WHERE 1=1 AND account_id = 0 AND task_name = 'task1'"
	mock.ExpectExec(sql47).WillReturnResult(sqlmock.NewResult(1, 1))

	sql48 := "DELETE FROM `mo_catalog`.`mo_cdc_watermark` WHERE account_id = 0 AND task_id = 'taskID-1'"
	mock.ExpectExec(sql48).WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectExec("DELETE FROM `mo_catalog`.`mo_cdc_snapshot` WHERE account_id = 0 AND task_id = 'taskID-1'").WillReturnResult(sqlmock.NewResult(0, 0))

	sql49 := "DELETE FROM `mo_catalog`.`mo_cdc_task` WHERE account_id = 0 AND task_name = 'task1'"
	mock.ExpectExec(sql49).WillReturnResult(sqlmock.NewResult(1, 1))

	genSqlIdx := func(sql string) int {
		mSql45, err := regexp.MatchString(sql45, sql)
		assert.NoError(t, err)

		mSql49, err := regexp.MatchString(sql49, sql)
		assert.NoError(t, err)

		if mSql45 {
			return mSqlIdx30
		} else if mSql49 {
			return mSqlIdx31
		}
		return -1
	}
	//////////////////

	pu := config.ParameterUnit{}

	taskKeyMap := make(map[taskservice.CDCTaskKey]struct{})
	taskKeyMap[taskservice.CDCTaskKey{
		AccountId: sysAccountID,
		TaskId:    "taskID-1",
	}] = struct{}{}

	pu.TaskService = &testTaskService{
		db:         db,
		taskKeyMap: taskKeyMap,
		sqlExec: &testSqlExecutor{
			db:     db,
			genIdx: genSqlIdx,
		},
	}

	setPu("", &pu)

	tests := []struct {
		name    string
		args    args
		wantErr assert.ErrorAssertionFunc
	}{
		{
			name: "t1",
			args: args{
				ctx: ses.GetTxnCompileCtx().execCtx.reqCtx,
				ses: ses,
				st:  resume,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err = execInFrontend(tt.args.ses, tt.args.ses.GetTxnCompileCtx().execCtx)
			assert.NoError(t, err, fmt.Sprintf("updateCdc(%v, %v, %v)", tt.args.ctx, tt.args.ses, tt.args.st))
		})
	}
}

func newMrsForGetWatermark(rows [][]interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}

	col2 := &MysqlColumn{}
	col2.SetName("reldatabase")
	col2.SetColumnType(defines.MYSQL_TYPE_VARCHAR)

	col3 := &MysqlColumn{}
	col3.SetName("relname")
	col3.SetColumnType(defines.MYSQL_TYPE_VARCHAR)

	col5 := &MysqlColumn{}
	col5.SetName("watermark")
	col5.SetColumnType(defines.MYSQL_TYPE_VARCHAR)

	col6 := &MysqlColumn{}
	col6.SetName("err_msg")
	col6.SetColumnType(defines.MYSQL_TYPE_VARCHAR)

	mrs.AddColumn(col2)
	mrs.AddColumn(col3)
	mrs.AddColumn(col5)
	mrs.AddColumn(col6)

	for _, row := range rows {
		mrs.AddRow(row)
	}

	return mrs
}

func Test_GetWatermark(t *testing.T) {
	type args struct {
		ctx       context.Context
		dao       CDCDao
		accountId uint64
		taskId    string
	}

	bh := &backgroundExecTest{}
	bh.init()
	dao := NewCDCDao(nil, WithBGExecutor(bh))

	sql := cdc.CDCSQLBuilder.GetWatermarkSQL(sysAccountID, "taskID-1")
	mrs := newMrsForGetWatermark([][]interface{}{
		{"db1", "tb1", "0-0", ""},
	})
	bh.sql2result[sql] = mrs

	tests := []struct {
		name    string
		args    args
		wantS   string
		wantErr assert.ErrorAssertionFunc
	}{
		{
			name: "t1",
			args: args{
				ctx:       context.Background(),
				dao:       dao,
				accountId: uint64(sysAccountID),
				taskId:    "taskID-1",
			},
			wantS: "{\n  \"db1.tb1\": " + timestamp.Timestamp{}.ToStdTime().In(time.Local).String() + ",\n}",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			res, err := dao.GetTaskWatermark(
				tt.args.ctx,
				tt.args.accountId,
				tt.args.taskId,
			)
			assert.NoErrorf(
				t, err,
				"GetTaskWatermark(%v, %v, %v)",
				tt.args.ctx,
				tt.args.accountId,
				tt.args.taskId,
			)
			assert.Equal(t, tt.wantS, res)
		})
	}
}

func newMrsForGetTask(rows [][]interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}

	col1 := &MysqlColumn{}
	col1.SetName("reldatabase")
	col1.SetColumnType(defines.MYSQL_TYPE_VARCHAR)

	col2 := &MysqlColumn{}
	col2.SetName("reldatabase")
	col2.SetColumnType(defines.MYSQL_TYPE_VARCHAR)

	col3 := &MysqlColumn{}
	col3.SetName("relname")
	col3.SetColumnType(defines.MYSQL_TYPE_VARCHAR)

	col4 := &MysqlColumn{}
	col4.SetName("reldatabase")
	col4.SetColumnType(defines.MYSQL_TYPE_VARCHAR)

	col5 := &MysqlColumn{}
	col5.SetName("watermark")
	col5.SetColumnType(defines.MYSQL_TYPE_VARCHAR)

	col6 := &MysqlColumn{}
	col6.SetName("err_msg")
	col6.SetColumnType(defines.MYSQL_TYPE_VARCHAR)

	mrs.AddColumn(col1)
	mrs.AddColumn(col2)
	mrs.AddColumn(col3)
	mrs.AddColumn(col4)
	mrs.AddColumn(col5)
	mrs.AddColumn(col6)

	for _, row := range rows {
		mrs.AddRow(row)
	}

	return mrs
}

func Test_handleShowCdc(t *testing.T) {
	type args struct {
		ses     *Session
		execCtx *ExecCtx
		st      *tree.ShowCDC
	}

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ses := newTestSession(t, ctrl)
	defer ses.Close()

	show := &tree.ShowCDC{
		Option: &tree.AllOrNotCDC{All: true},
	}

	ses.GetTxnCompileCtx().execCtx = &ExecCtx{
		reqCtx: context.Background(),
		stmt:   show,
	}

	bh := &backgroundExecTest{}
	bh.init()

	sourceUri, err := cdc.JsonEncode(&cdc.UriInfo{
		User: "root",
		Ip:   "127.0.0.1",
		Port: 6001,
	})
	assert.NoError(t, err)

	sinkUri, err := cdc.JsonEncode(&cdc.UriInfo{
		User: "root",
		Ip:   "127.0.0.1",
		Port: 6001,
	})
	assert.NoError(t, err)

	sql := cdc.CDCSQLBuilder.ShowTaskSQL(sysAccountID, true, "")
	mrs := newMrsForGetTask([][]interface{}{
		{"taskID-1", "task1", sourceUri, sinkUri, cdc.CDCState_Running, ""},
	})
	bh.sql2result[sql] = mrs

	sql = cdc.CDCSQLBuilder.GetWatermarkSQL(sysAccountID, "taskID-1")
	mrs = newMrsForGetWatermark([][]interface{}{
		{"db1", "tb1", "0-0", ""},
	})
	bh.sql2result[sql] = mrs

	bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
	defer bhStub.Reset()

	///////////mock engine
	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	eng.EXPECT().Hints().Return(engine.Hints{
		CommitOrRollbackTimeout: time.Second,
	}).AnyTimes()
	eng.EXPECT().LatestLogtailAppliedTime().Return(timestamp.Timestamp{}).AnyTimes()

	table := mock_frontend.NewMockRelation(ctrl)

	tableDef := &plan.TableDef{
		Pkey: &plan.PrimaryKeyDef{
			Names: []string{
				"a",
			},
		},
	}

	table.EXPECT().CopyTableDef(gomock.Any()).Return(tableDef).AnyTimes()

	eng.EXPECT().GetRelationById(gomock.Any(), gomock.Any(), gomock.Any()).Return("", "", table, nil).AnyTimes()

	txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
	txnOperator.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
	eng.EXPECT().Database(gomock.Any(), gomock.Any(), txnOperator).Return(nil, nil).AnyTimes()

	txnOperator.EXPECT().Commit(gomock.Any()).Return(nil).AnyTimes()
	txnOperator.EXPECT().Rollback(gomock.Any()).Return(nil).AnyTimes()
	txnOperator.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
	txnOperator.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), gomock.Any()).Return(uint64(1), nil).AnyTimes()
	txnOperator.EXPECT().ExitRunSqlWithToken(gomock.Any()).Return().AnyTimes()
	txnOperator.EXPECT().SnapshotTS().Return(timestamp.Timestamp{}).AnyTimes()

	txnClient := mock_frontend.NewMockTxnClient(ctrl)
	txnClient.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).Return(txnOperator, nil).AnyTimes()

	pu := config.ParameterUnit{
		StorageEngine: eng,
		TxnClient:     txnClient,
	}
	setPu("", &pu)

	//////////

	tests := []struct {
		name    string
		args    args
		wantErr assert.ErrorAssertionFunc
	}{
		{
			name: "t1",
			args: args{
				ses:     ses,
				execCtx: ses.GetTxnCompileCtx().execCtx,
				st:      show,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err = execInFrontend(tt.args.ses, tt.args.ses.GetTxnCompileCtx().execCtx)
			assert.NoError(t, err)
			rs := tt.args.ses.GetMysqlResultSet()
			taskId, err := rs.GetString(tt.args.execCtx.reqCtx, 0, 0)
			assert.NoError(t, err)
			assert.Equal(t, "taskID-1", taskId)
		})
	}
}

func TestCdcTask_Resume(t *testing.T) {
	executor := &CDCTaskExecutor{
		activeRoutine: cdc.NewCdcActiveRoutine(),
		spec: &task.CreateCdcDetails{
			TaskName: "task1",
			Accounts: []*task.Account{{Id: 1}}, // Add account for clearAllTableErrors
		},
		stateMachine: NewExecutorStateMachine(),
		holdCh:       make(chan int, 1),
		startFunc: func(_ context.Context) error {
			return nil
		},
	}

	// Initialize minimal ie for clearAllTableErrors
	u, ie := cdc.InitCDCWatermarkUpdaterForTest(t)
	u.Start(context.Background())
	defer u.Stop()
	executor.ie = ie

	// Transition to Paused state first
	_ = executor.stateMachine.Transition(TransitionStart)
	_ = executor.stateMachine.Transition(TransitionStartSuccess)
	_ = executor.stateMachine.Transition(TransitionPause)
	_ = executor.stateMachine.Transition(TransitionPauseComplete)

	err := executor.Resume()
	assert.NoErrorf(t, err, "Resume()")
}

func TestCDCTaskExecutorMatchesModeTwoSourcePatterns(t *testing.T) {
	exec := &CDCTaskExecutor{tables: cdc.PatternTuples{
		SourceCaseMode: 2,
		Pts: []*cdc.PatternTuple{{
			Source: cdc.PatternTable{Database: "SourceDB", Table: "Orders"},
			Sink:   cdc.PatternTable{Database: "sink", Table: "target"},
		}},
	}}
	info := &cdc.DbTableInfo{HasUserPrimaryKey: true}
	localInfo := info.Clone()
	require.True(t, exec.matchAnyPattern("sourcedb.orders", localInfo))
	require.True(t, exec.matchesAnySourcePattern("SOURCEDB.ORDERS"))
	require.Equal(t, "sink", localInfo.SinkDbName)
	require.Equal(t, "target", localInfo.SinkTblName)
	// Detector metadata is shared with scanner callbacks and must remain
	// untouched; sink routing belongs only to the task-local clone.
	require.Empty(t, info.SinkDbName)
	require.Empty(t, info.SinkTblName)

	exec.tables.SourceCaseMode = 0
	require.False(t, exec.matchAnyPattern("sourcedb.orders", &cdc.DbTableInfo{HasUserPrimaryKey: true}))
	require.False(t, exec.matchesAnySourcePattern("SOURCEDB.ORDERS"))

	// The shared detector deliberately scans a mode-2 candidate superset. A
	// task must not bind a Greek final-sigma identifier that has a distinct
	// MatrixOne canonical key from the configured source.
	exec.tables.SourceCaseMode = 2
	exec.tables.Pts[0].Source = cdc.PatternTable{Database: "Σdb", Table: "orders"}
	require.True(t, exec.matchesAnySourcePattern("σdb.ORDERS"))
	require.False(t, exec.matchesAnySourcePattern("ςdb.orders"))
}

func TestCdcTask_Restart(t *testing.T) {
	var timeoutReports atomic.Int32
	previousReporter := errutil.GetReportErrorFunc()
	errutil.SetErrorReporter(func(ctx context.Context, err error, depth int) {
		if strings.Contains(err.Error(), "CDC restart startup timed out") {
			timeoutReports.Add(1)
		}
		previousReporter(ctx, err, depth)
	})
	t.Cleanup(func() { errutil.SetErrorReporter(previousReporter) })
	u, _ := cdc.InitCDCWatermarkUpdaterForTest(t)
	u.Start(context.Background())
	defer u.Stop()

	cdcTask := &CDCTaskExecutor{
		activeRoutine:    cdc.NewCdcActiveRoutine(),
		watermarkUpdater: u,
		cnUUID:           "test-uuid",
		spec: &task.CreateCdcDetails{
			TaskId:   "task1",
			TaskName: "task1",
		},
		holdCh:       make(chan int, 1),
		stateMachine: NewExecutorStateMachine(),
		startFunc: func(_ context.Context) error {
			return nil
		},
	}
	// Must be in Running state to Restart
	_ = cdcTask.stateMachine.Transition(TransitionStart)
	_ = cdcTask.stateMachine.Transition(TransitionStartSuccess)

	err := cdcTask.Restart()
	assert.NoErrorf(t, err, "Restart()")
	require.Zero(t, timeoutReports.Load(), "successful restart must not report a timeout")
}

func TestCdcTask_Pause(t *testing.T) {
	for _, failed := range []bool{false, true} {
		name := "running"
		if failed {
			name = "failed"
		}
		t.Run(name, func(t *testing.T) {
			executor := &CDCTaskExecutor{
				activeRoutine:  cdc.NewCdcActiveRoutine(),
				cnUUID:         "test-cn",
				runningReaders: &sync.Map{},
				spec: &task.CreateCdcDetails{
					TaskId:   "task1",
					TaskName: "task1",
				},
				stateMachine: NewExecutorStateMachine(),
				holdCh:       make(chan int, 1),
			}
			require.NoError(t, executor.stateMachine.Transition(TransitionStart))
			require.NoError(t, executor.stateMachine.Transition(TransitionStartSuccess))
			if failed {
				require.NoError(t, executor.stateMachine.SetFailed("startup or table failure"))
			}
			var closeCalls, waitCalls atomic.Int32
			executor.runningReaders.Store("db.table", &mockChangeReader{closeCalls: &closeCalls, waitCalls: &waitCalls})
			oldGeneration := executor.callbackGeneration.Load()
			require.NoError(t, executor.Pause())
			require.NoError(t, executor.Pause())
			require.Equal(t, StatePaused, executor.stateMachine.State())
			require.Equal(t, int32(1), closeCalls.Load())
			require.Equal(t, int32(1), waitCalls.Load())
			require.Equal(t, oldGeneration+1, executor.callbackGeneration.Load())
		})
	}
}

func TestCdcTask_PauseAlreadyPausedIsIdempotent(t *testing.T) {
	executor := &CDCTaskExecutor{
		spec: &task.CreateCdcDetails{
			TaskId:   "task1",
			TaskName: "task1",
		},
		stateMachine: NewExecutorStateMachine(),
	}
	require.NoError(t, executor.stateMachine.Transition(TransitionStart))
	require.NoError(t, executor.stateMachine.Transition(TransitionStartSuccess))
	require.NoError(t, executor.stateMachine.Transition(TransitionPause))
	require.NoError(t, executor.stateMachine.Transition(TransitionPauseComplete))

	require.NoError(t, executor.Pause())
	require.Equal(t, StatePaused, executor.stateMachine.State())
}

func TestCDCPauseTaskCompleteHookUpdatesCatalogState(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	sql := "UPDATE `mo_catalog`.`mo_cdc_task` SET state = 'paused' WHERE 1=1 AND account_id = 1 AND task_id = 'task1' AND state = 'pausing'"
	mock.ExpectExec(sql).WillReturnResult(sqlmock.NewResult(1, 1))

	hook := CDCPauseTaskCompleteHook(func() ie.InternalExecutor {
		return &testIE{
			db: db,
			genIdx: func(sql string) int {
				return -1
			},
		}
	})

	require.NoError(t, hook(context.Background(), task.DaemonTask{
		Details: &task.Details{
			Details: &task.Details_CreateCdc{
				CreateCdc: &task.CreateCdcDetails{
					TaskId:   "task1",
					TaskName: "task1",
					Accounts: []*task.Account{
						{Id: 1},
					},
				},
			},
		},
	}))
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestCDCPauseTaskCompleteHookAlreadyPausedIsIdempotent(t *testing.T) {
	exec := &cdcCatalogStateExecutor{
		state:        cdc.CDCState_Pausing,
		currentState: cdc.CDCState_Pausing,
		targetState:  cdc.CDCState_Paused,
	}
	hook := CDCPauseTaskCompleteHook(func() ie.InternalExecutor {
		return exec
	})
	daemonTask := task.DaemonTask{
		Details: &task.Details{
			Details: &task.Details_CreateCdc{
				CreateCdc: &task.CreateCdcDetails{
					TaskId:   "task1",
					TaskName: "task1",
					Accounts: []*task.Account{
						{Id: 1},
					},
				},
			},
		},
	}

	require.NoError(t, hook(context.Background(), daemonTask))
	require.Equal(t, cdc.CDCState_Paused, exec.getState())

	// Simulate a task-runner restart: the in-memory pause completion marker is
	// gone, but the catalog transition committed before the restart.
	require.NoError(t, hook(context.Background(), daemonTask))
	require.Equal(t, cdc.CDCState_Paused, exec.getState())
}

func TestCDCPauseTaskCompleteHookRejectsConflictingCatalogState(t *testing.T) {
	capture := &captureExecContextIE{
		affectedRows:     0,
		hasAffectedRows:  true,
		catalogState:     cdc.CDCState_Failed,
		catalogStateRows: 1,
	}
	hook := CDCPauseTaskCompleteHook(func() ie.InternalExecutor {
		return capture
	})

	err := hook(context.Background(), task.DaemonTask{
		Details: &task.Details{
			Details: &task.Details_CreateCdc{
				CreateCdc: &task.CreateCdcDetails{
					TaskId:   "task1",
					TaskName: "task1",
					Accounts: []*task.Account{
						{Id: 1},
					},
				},
			},
		},
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "conflicting catalog state failed")
	require.Contains(t, capture.querySQL, "SELECT state")
}

func TestCDCPauseTaskCompleteHookReportsMissingCatalogRow(t *testing.T) {
	capture := &captureExecContextIE{
		affectedRows:    0,
		hasAffectedRows: true,
	}
	hook := CDCPauseTaskCompleteHook(func() ie.InternalExecutor {
		return capture
	})

	err := hook(context.Background(), task.DaemonTask{
		Details: &task.Details{
			Details: &task.Details_CreateCdc{
				CreateCdc: &task.CreateCdcDetails{
					TaskId:   "task1",
					TaskName: "task1",
					Accounts: []*task.Account{
						{Id: 1},
					},
				},
			},
		},
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "found no catalog row")
	require.Contains(t, capture.querySQL, "SELECT state")
}

func TestCDCPauseTaskCompleteHookUsesFreshContext(t *testing.T) {
	capture := &captureExecContextIE{}
	hook := CDCPauseTaskCompleteHook(func() ie.InternalExecutor {
		return capture
	})

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	require.NoError(t, hook(ctx, task.DaemonTask{
		Details: &task.Details{
			Details: &task.Details_CreateCdc{
				CreateCdc: &task.CreateCdcDetails{
					TaskId:   "task1",
					TaskName: "task1",
					Accounts: []*task.Account{
						{Id: 1},
					},
				},
			},
		},
	}))
	require.NoError(t, capture.execCtxErr)
	require.Contains(t, capture.execSQL, "state = 'paused'")
	require.Contains(t, capture.execSQL, "AND state = 'pausing'")
}

func TestCDCTaskUpdateErrMsgRequiresRunningState(t *testing.T) {
	capture := &captureExecContextIE{}
	executor := &CDCTaskExecutor{
		spec: &task.CreateCdcDetails{
			TaskId: "task1",
			Accounts: []*task.Account{
				{Id: 1},
			},
		},
		ie: capture,
	}

	require.NoError(t, executor.updateErrMsg(context.Background(), "permanent error"))
	require.Contains(t, capture.execSQL, "SET state = 'failed'")
	require.Contains(t, capture.execSQL, "err_msg = 'permanent error'")
	require.Contains(t, capture.execSQL, "AND state = 'running'")
}

func TestCDCTaskUpdateErrMsgUsesRestartCatalogState(t *testing.T) {
	for _, currentState := range []string{cdc.CDCState_Failed, cdc.CDCState_Paused} {
		t.Run(currentState, func(t *testing.T) {
			capture := &captureExecContextIE{}
			executor := &CDCTaskExecutor{
				spec: &task.CreateCdcDetails{
					TaskId:   "task1",
					Accounts: []*task.Account{{Id: 1}},
				},
				ie: capture,
			}

			require.NoError(t, executor.updateErrMsgWithCurrentState(context.Background(), "", currentState))
			require.Contains(t, capture.execSQL, "SET state = 'running'")
			require.Contains(t, capture.execSQL, "AND state = '"+currentState+"'")
		})
	}
}

func TestCDCTaskStartupUpdateRequiresExactAdmissionState(t *testing.T) {
	for _, tt := range []struct {
		name             string
		restartAdmission bool
		expectedState    string
	}{
		{name: "ordinary start", expectedState: cdc.CDCState_Running},
		{name: "restart admission", restartAdmission: true, expectedState: cdc.CDCState_Restarting},
	} {
		t.Run(tt.name, func(t *testing.T) {
			capture := &captureExecContextIE{}
			executor := &CDCTaskExecutor{
				spec: &task.CreateCdcDetails{
					TaskId:   "task1",
					Accounts: []*task.Account{{Id: 1}},
				},
				ie: capture,
			}

			require.NoError(t, executor.updateErrMsgForStartup(context.Background(), "", "", false, tt.restartAdmission))
			require.Contains(t, capture.execSQL, "AND state = '"+tt.expectedState+"'")
			require.NotContains(t, capture.execSQL, "state IN")
		})
	}
}

func TestCDCTaskRestartStartupDoesNotOverwriteCompletedPause(t *testing.T) {
	ctx := context.Background()
	spec := &task.CreateCdcDetails{
		TaskId:   "task1",
		TaskName: "task1",
		Accounts: []*task.Account{{Id: 1}},
	}
	exec := &cdcCatalogStateExecutor{
		state:        cdc.CDCState_Restarting,
		currentState: cdc.CDCState_Restarting,
		targetState:  cdc.CDCState_Running,
	}
	cdcTask := &CDCTaskExecutor{spec: spec, ie: exec}

	// This models a PAUSE that completes after restart admission but before the
	// replacement publishes readiness. The startup CAS must leave paused alone.
	exec.setState(cdc.CDCState_Paused)
	err := cdcTask.updateErrMsgForStartup(ctx, "", "", false, true)
	require.ErrorContains(t, err, "conflicting catalog state paused")
	require.Equal(t, cdc.CDCState_Paused, exec.getState())
	require.Contains(t, exec.execSQL, "AND state = 'restarting'")
}

func TestCDCTaskUpdateErrMsgRejectsConflictingCatalogState(t *testing.T) {
	capture := &captureExecContextIE{
		affectedRows:     0,
		hasAffectedRows:  true,
		catalogState:     cdc.CDCState_Pausing,
		catalogStateRows: 1,
	}
	executor := &CDCTaskExecutor{
		spec: &task.CreateCdcDetails{
			TaskId: "task1",
			Accounts: []*task.Account{
				{Id: 1},
			},
		},
		ie: capture,
	}

	err := executor.updateErrMsg(context.Background(), "permanent error")
	require.Error(t, err)
	require.Contains(t, err.Error(), "conflicting catalog state pausing")
	require.Contains(t, capture.execSQL, "AND state = 'running'")
	require.Contains(t, capture.querySQL, "SELECT state")
}

func TestCDCTaskUpdateErrMsgAlreadyInTargetStateAllowsZeroAffectedRows(t *testing.T) {
	capture := &captureExecContextIE{
		affectedRows:     0,
		hasAffectedRows:  true,
		catalogState:     cdc.CDCState_Running,
		catalogStateRows: 1,
	}
	executor := &CDCTaskExecutor{
		spec: &task.CreateCdcDetails{
			TaskId: "task1",
			Accounts: []*task.Account{
				{Id: 1},
			},
		},
		ie: capture,
	}

	require.NoError(t, executor.updateErrMsg(context.Background(), ""))
	require.Contains(t, capture.execSQL, "SET state = 'running'")
	require.Contains(t, capture.execSQL, "AND state = 'running'")
	require.Contains(t, capture.querySQL, "SELECT state")
}

func TestCDCTaskUpdateErrMsgRejectsTargetStateWithStaleError(t *testing.T) {
	capture := &captureExecContextIE{
		affectedRows:     0,
		hasAffectedRows:  true,
		catalogState:     cdc.CDCState_Running,
		catalogErrMsg:    "permanent table error",
		catalogStateRows: 1,
	}
	executor := &CDCTaskExecutor{
		spec: &task.CreateCdcDetails{
			TaskId:   "task1",
			Accounts: []*task.Account{{Id: 1}},
		},
		ie: capture,
	}

	err := executor.updateErrMsg(context.Background(), "")
	require.ErrorContains(t, err, "conflicting catalog err_msg")
	require.Contains(t, capture.querySQL, "SELECT state, err_msg")
}

func TestExecCDCSQLWithAffectedRowsPropagatesExecError(t *testing.T) {
	capture := &captureExecContextIE{
		execErr: errors.New("exec failed"),
	}

	err := execCDCSQLWithAffectedRows(
		context.Background(),
		capture,
		"update cdc task",
		1,
		"task1",
		cdc.CDCState_Failed,
		cdc.CDCState_Running,
		nil,
	)
	require.ErrorContains(t, err, "exec failed")
	require.Equal(t, "update cdc task", capture.execSQL)
}

func TestExecCDCSQLWithAffectedRowsRejectsUnexpectedRowCount(t *testing.T) {
	capture := &captureExecContextIE{
		affectedRows:    2,
		hasAffectedRows: true,
	}

	err := execCDCSQLWithAffectedRows(
		context.Background(),
		capture,
		"update cdc task",
		1,
		"task1",
		cdc.CDCState_Failed,
		cdc.CDCState_Running,
		nil,
	)
	require.ErrorContains(t, err, "affected 2 rows")
	require.Empty(t, capture.querySQL)
}

func TestExecCDCSQLWithAffectedRowsFallsBackWithoutStatus(t *testing.T) {
	capture := &captureExecOnlyIE{}

	require.NoError(t, execCDCSQLWithAffectedRows(
		context.Background(),
		capture,
		"update cdc task",
		1,
		"task1",
		cdc.CDCState_Failed,
		cdc.CDCState_Running,
		nil,
	))
	require.Equal(t, "update cdc task", capture.execSQL)
}

func TestValidateCDCStateTransitionResultReportsQueryFailures(t *testing.T) {
	tests := []struct {
		name        string
		exec        ie.InternalExecutor
		errContains string
	}{
		{
			name:        "nil result",
			exec:        &nilQueryResultIE{},
			errContains: "query returned no result",
		},
		{
			name: "query error",
			exec: &captureExecContextIE{
				queryErr: errors.New("query failed"),
			},
			errContains: "query failed",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateCDCStateTransitionResult(
				context.Background(),
				tt.exec,
				1,
				"task1",
				cdc.CDCState_Running,
				cdc.CDCState_Failed,
				nil,
			)
			require.ErrorContains(t, err, tt.errContains)
		})
	}
}

type cdcCatalogStateExecutor struct {
	mu                 sync.Mutex
	state              string
	errMsg             string
	currentState       string
	targetState        string
	execSQL            string
	execSQLs           []string
	querySQL           string
	tableErrorsCleared bool
}

// claimLossWatermarkCatalog is a tiny durable catalog model for the takeover
// regression below. It understands only the owner-claim/checkpoint statements
// emitted by CDCWatermarkUpdater, but unlike the older cancellation test it
// keeps owner_generation and watermark in one shared row across executors.
type claimLossWatermarkCatalog struct {
	mu              sync.Mutex
	ownerGeneration uint64
	watermark       string
	deleted         bool
}

var (
	claimOwnerNumberRE = regexp.MustCompile(`owner_generation\s*=\s*GREATEST\(owner_generation,\s*([0-9]+)\)`)
	claimWatermarkRE   = regexp.MustCompile(`'([0-9]+-[0-9]+)'`)
	claimCheckpointRE  = regexp.MustCompile(`,\s*([0-9]+)\s+AS owner_generation`)
)

func (c *claimLossWatermarkCatalog) Exec(_ context.Context, sql string, _ ie.SessionOverrideOptions) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if strings.Contains(sql, "DELETE FROM `mo_catalog`.`mo_cdc_watermark`") {
		c.deleted = true
		c.watermark = ""
		return nil
	}
	if match := claimOwnerNumberRE.FindStringSubmatch(sql); len(match) == 2 {
		owner, err := strconv.ParseUint(match[1], 10, 64)
		if err != nil {
			return err
		}
		if owner > c.ownerGeneration {
			c.ownerGeneration = owner
		}
		if c.watermark == "" {
			c.watermark = "0-0"
		}
		c.deleted = false
		return nil
	}
	if strings.Contains(sql, "mo_cdc_watermark") {
		watermark := claimWatermarkRE.FindStringSubmatch(sql)
		owner := claimCheckpointRE.FindStringSubmatch(sql)
		if len(watermark) == 2 && len(owner) == 2 {
			candidate, err := strconv.ParseUint(owner[1], 10, 64)
			if err != nil {
				return err
			}
			// The real guarded UPDATE applies the same owner predicate. Keep the
			// model strict so an old executor's delayed checkpoint would be
			// observable if it ever ran after takeover.
			// Checkpoint UPDATE is not an upsert in the real catalog. A delayed
			// write after terminal cleanup must not recreate a missing watermark
			// row and make this model more permissive than production storage.
			if candidate == c.ownerGeneration && !c.deleted && c.watermark != "" {
				c.watermark = watermark[1]
				c.deleted = false
			}
		}
	}
	return nil
}

func (c *claimLossWatermarkCatalog) Query(_ context.Context, sql string, _ ie.SessionOverrideOptions) ie.InternalExecResult {
	c.mu.Lock()
	defer c.mu.Unlock()
	if strings.HasPrefix(sql, "SELECT owner_generation, watermark, source_table_id") {
		if c.deleted {
			return &claimLossWatermarkResult{}
		}
		watermark := c.watermark
		if watermark == "" {
			watermark = "0-0"
		}
		return &claimLossWatermarkResult{rows: [][]string{{
			strconv.FormatUint(c.ownerGeneration, 10), watermark, "1",
		}}}
	}
	if strings.HasPrefix(sql, "SELECT watermark, source_table_id") {
		if c.deleted || c.watermark == "" {
			return &claimLossWatermarkResult{}
		}
		return &claimLossWatermarkResult{rows: [][]string{{c.watermark, "1"}}}
	}
	return &claimLossWatermarkResult{err: errors.New("unexpected watermark catalog query")}
}

func (*claimLossWatermarkCatalog) ApplySessionOverride(ie.SessionOverrideOptions) {}

type claimLossWatermarkResult struct {
	rows [][]string
	err  error
}

func (r *claimLossWatermarkResult) Error() error      { return r.err }
func (*claimLossWatermarkResult) ColumnCount() uint64 { return 0 }
func (*claimLossWatermarkResult) Column(context.Context, uint64) (string, uint8, bool, error) {
	return "", 0, false, nil
}
func (r *claimLossWatermarkResult) RowCount() uint64 { return uint64(len(r.rows)) }
func (r *claimLossWatermarkResult) Row(_ context.Context, i uint64) ([]interface{}, error) {
	row := make([]interface{}, len(r.rows[i]))
	for j, value := range r.rows[i] {
		row[j] = value
	}
	return row, nil
}
func (*claimLossWatermarkResult) Value(context.Context, uint64, uint64) (interface{}, error) {
	return nil, nil
}
func (r *claimLossWatermarkResult) GetUint64(_ context.Context, i, j uint64) (uint64, error) {
	return strconv.ParseUint(r.rows[i][j], 10, 64)
}
func (*claimLossWatermarkResult) GetFloat64(context.Context, uint64, uint64) (float64, error) {
	return 0, nil
}
func (r *claimLossWatermarkResult) GetString(_ context.Context, i, j uint64) (string, error) {
	return r.rows[i][j], nil
}

func (e *cdcCatalogStateExecutor) Exec(ctx context.Context, sql string, options ie.SessionOverrideOptions) error {
	_, err := e.ExecWithStatus(ctx, sql, options)
	return err
}

func (e *cdcCatalogStateExecutor) ExecWithStatus(ctx context.Context, sql string, options ie.SessionOverrideOptions) (ie.InternalExecStatus, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.execSQL = sql
	e.execSQLs = append(e.execSQLs, sql)
	if strings.Contains(sql, "UPDATE `mo_catalog`.`mo_cdc_watermark` SET err_msg = ''") {
		e.tableErrorsCleared = true
	}
	if !strings.Contains(sql, "UPDATE `mo_catalog`.`mo_cdc_task` SET state =") {
		return ie.InternalExecStatus{AffectedRows: 1}, nil
	}
	if e.state != e.currentState {
		return ie.InternalExecStatus{AffectedRows: 0}, nil
	}
	e.state = e.targetState
	const errMsgPrefix = "err_msg = '"
	if start := strings.Index(sql, errMsgPrefix); start >= 0 {
		remaining := sql[start+len(errMsgPrefix):]
		if end := strings.Index(remaining, "' WHERE"); end >= 0 {
			e.errMsg = strings.ReplaceAll(remaining[:end], "''", "'")
		}
	}
	return ie.InternalExecStatus{AffectedRows: 1}, nil
}

func (e *cdcCatalogStateExecutor) Query(ctx context.Context, sql string, options ie.SessionOverrideOptions) ie.InternalExecResult {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.querySQL = sql
	return &cdcStateQueryResult{
		state:  e.state,
		errMsg: e.errMsg,
		rows:   1,
	}
}

func (e *cdcCatalogStateExecutor) ApplySessionOverride(options ie.SessionOverrideOptions) {
}

func (e *cdcCatalogStateExecutor) setState(state string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.state = state
}

func (e *cdcCatalogStateExecutor) getState() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.state
}

func (e *cdcCatalogStateExecutor) setTransition(currentState, targetState string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.currentState = currentState
	e.targetState = targetState
}

func (e *cdcCatalogStateExecutor) getErrMsg() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.errMsg
}

func (e *cdcCatalogStateExecutor) tableErrorsAreCleared() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.tableErrorsCleared
}

func (e *cdcCatalogStateExecutor) capturedExecSQLs() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.execSQLs...)
}

func TestCDCStateTransitionDoesNotOverwriteConcurrentCatalogState(t *testing.T) {
	ctx := context.Background()
	wasFaultEnabled := fault.Status()
	fault.Enable()
	defer func() {
		if !wasFaultEnabled {
			fault.Disable()
		}
	}()

	spec := &task.CreateCdcDetails{
		TaskId:   "task1",
		TaskName: "task1",
		Accounts: []*task.Account{
			{Id: 1},
		},
	}

	tests := []struct {
		name            string
		currentState    string
		targetState     string
		concurrentState string
		run             func(*cdcCatalogStateExecutor) error
		assertSQL       func(*testing.T, string)
	}{
		{
			name:            "running to failed",
			currentState:    cdc.CDCState_Running,
			targetState:     cdc.CDCState_Failed,
			concurrentState: cdc.CDCState_Pausing,
			run: func(exec *cdcCatalogStateExecutor) error {
				cdcTask := &CDCTaskExecutor{spec: spec, ie: exec}
				return cdcTask.updateErrMsg(ctx, "permanent error")
			},
			assertSQL: func(t *testing.T, sql string) {
				require.Contains(t, sql, "SET state = 'failed'")
				require.Contains(t, sql, "AND state = 'running'")
			},
		},
		{
			name:            "running to running",
			currentState:    cdc.CDCState_Running,
			targetState:     cdc.CDCState_Running,
			concurrentState: cdc.CDCState_Pausing,
			run: func(exec *cdcCatalogStateExecutor) error {
				cdcTask := &CDCTaskExecutor{spec: spec, ie: exec}
				return cdcTask.updateErrMsg(ctx, "")
			},
			assertSQL: func(t *testing.T, sql string) {
				require.Contains(t, sql, "SET state = 'running'")
				require.Contains(t, sql, "AND state = 'running'")
			},
		},
		{
			name:            "pausing to paused",
			currentState:    cdc.CDCState_Pausing,
			targetState:     cdc.CDCState_Paused,
			concurrentState: cdc.CDCState_Failed,
			run: func(exec *cdcCatalogStateExecutor) error {
				return updateCDCTaskState(ctx, func() ie.InternalExecutor { return exec }, spec, cdc.CDCState_Paused)
			},
			assertSQL: func(t *testing.T, sql string) {
				require.Contains(t, sql, "SET state = 'paused'")
				require.Contains(t, sql, "AND state = 'pausing'")
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.NoError(t, fault.AddFaultPoint(ctx, cdcStateTransitionFaultPoint(tt.currentState, tt.targetState), ":::", "wait", 0, "", false))
			defer fault.RemoveFaultPoint(ctx, cdcStateTransitionFaultPoint(tt.currentState, tt.targetState))
			waitersPoint := cdcStateTransitionFaultPoint(tt.currentState, tt.targetState) + "/waiters"
			require.NoError(t, fault.AddFaultPoint(ctx, waitersPoint, ":::", "getwaiters", 0, cdcStateTransitionFaultPoint(tt.currentState, tt.targetState), false))
			defer fault.RemoveFaultPoint(ctx, waitersPoint)
			notifyPoint := cdcStateTransitionFaultPoint(tt.currentState, tt.targetState) + "/notify"
			require.NoError(t, fault.AddFaultPoint(ctx, notifyPoint, ":::", "notifyall", 0, cdcStateTransitionFaultPoint(tt.currentState, tt.targetState), false))
			defer fault.RemoveFaultPoint(ctx, notifyPoint)
			defer fault.TriggerFault(notifyPoint)

			exec := &cdcCatalogStateExecutor{
				state:        tt.currentState,
				currentState: tt.currentState,
				targetState:  tt.targetState,
			}
			errCh := make(chan error, 1)
			go func() {
				errCh <- tt.run(exec)
			}()

			require.Eventually(t, func() bool {
				n, _, ok := fault.TriggerFault(waitersPoint)
				return ok && n == 1
			}, time.Second, 10*time.Millisecond)

			exec.setState(tt.concurrentState)
			_, _, ok := fault.TriggerFault(notifyPoint)
			require.True(t, ok)

			err := <-errCh
			require.Error(t, err)
			require.Contains(t, err.Error(), "conflicting catalog state "+tt.concurrentState)
			require.Equal(t, tt.concurrentState, exec.getState())
			tt.assertSQL(t, exec.execSQL)
		})
	}
}

func TestCdcTask_PauseWhileStarting(t *testing.T) {
	holdCh := make(chan int, 1)
	executor := &CDCTaskExecutor{
		activeRoutine:  cdc.NewCdcActiveRoutine(),
		cnUUID:         "test-cn",
		runningReaders: &sync.Map{},
		spec: &task.CreateCdcDetails{
			TaskId:   "task1",
			TaskName: "task1",
		},
		stateMachine: NewExecutorStateMachine(),
		holdCh:       holdCh,
	}
	require.NoError(t, executor.stateMachine.Transition(TransitionStart))

	err := executor.Pause()
	assert.NoError(t, err)
	assert.Equal(t, StatePaused, executor.stateMachine.State())
	select {
	case <-holdCh:
		// value placed by Pause to unblock Start; drain to keep channel clean
	default:
	}
}

func TestCdcTask_Cancel(t *testing.T) {
	ch := make(chan int, 1)
	go func() {
		<-ch
	}()

	u, _ := cdc.InitCDCWatermarkUpdaterForTest(t)
	u.Start(context.Background())
	defer u.Stop()
	executor := &CDCTaskExecutor{
		activeRoutine:    cdc.NewCdcActiveRoutine(),
		watermarkUpdater: u,
		cnUUID:           "test-cn",
		runningReaders:   &sync.Map{},
		spec: &task.CreateCdcDetails{
			TaskId:   "task1",
			TaskName: "task1",
		},
		stateMachine: NewExecutorStateMachine(),
		holdCh:       ch,
	}
	// Transition to Running state
	_ = executor.stateMachine.Transition(TransitionStart)
	_ = executor.stateMachine.Transition(TransitionStartSuccess)

	err := executor.Cancel()
	assert.NoErrorf(t, err, "Cancel()")
}

func TestCdcTaskCancelFinalizesWatermarks(t *testing.T) {
	for _, paused := range []bool{false, true} {
		name := "running"
		if paused {
			name = "paused"
		}
		t.Run(name, func(t *testing.T) {
			capture := &cdcCatalogStateExecutor{}
			updater := cdc.NewCDCWatermarkUpdater(
				t.Name(),
				capture,
				cdc.WithCronJobInterval(time.Hour),
			)
			updater.Start(context.Background())
			defer updater.Stop()

			key := cdc.WatermarkKey{
				AccountId: 1,
				TaskId:    "task-finalize",
				DBName:    "db",
				TableName: "table",
			}
			watermark := types.BuildTS(10, 1)
			require.NoError(t, updater.UpdateWatermarkOnly(context.Background(), &key, &watermark))

			executor := &CDCTaskExecutor{
				activeRoutine:    cdc.NewCdcActiveRoutine(),
				watermarkUpdater: updater,
				cnUUID:           "test-cn",
				runningReaders:   &sync.Map{},
				spec: &task.CreateCdcDetails{
					TaskId:   key.TaskId,
					TaskName: "task-finalize",
					Accounts: []*task.Account{{Id: key.AccountId}},
				},
				stateMachine: NewExecutorStateMachine(),
				holdCh:       make(chan int, 1),
			}
			require.NoError(t, executor.stateMachine.Transition(TransitionStart))
			require.NoError(t, executor.stateMachine.Transition(TransitionStartSuccess))
			if paused {
				require.NoError(t, executor.stateMachine.Transition(TransitionPause))
				require.NoError(t, executor.stateMachine.Transition(TransitionPauseComplete))
			}

			require.NoError(t, executor.Cancel())
			require.Equal(t, StateCancelled, executor.stateMachine.State())
			_, err := updater.GetFromCache(context.Background(), &key)
			require.ErrorIs(t, err, cdc.ErrNoWatermarkFound)

			sqls := capture.capturedExecSQLs()
			require.NotEmpty(t, sqls)
			require.Equal(t, cdc.CDCSQLBuilder.DeleteWatermarkSQL(key.AccountId, key.TaskId), sqls[len(sqls)-1])
		})
	}
}

func TestCdcTaskCancelWithoutWatermarkCleanupPreservesProgress(t *testing.T) {
	capture := &cdcCatalogStateExecutor{}
	updater := cdc.NewCDCWatermarkUpdater(
		t.Name(),
		capture,
		cdc.WithCronJobInterval(time.Hour),
	)
	updater.Start(context.Background())
	defer updater.Stop()

	key := cdc.WatermarkKey{
		AccountId: 1,
		TaskId:    "task-claim-loss",
		DBName:    "db",
		TableName: "table",
	}
	watermark := types.BuildTS(10, 1)
	require.NoError(t, updater.UpdateWatermarkOnly(context.Background(), &key, &watermark))
	require.NoError(t, updater.ForceFlush(context.Background()))

	executor := &CDCTaskExecutor{
		activeRoutine:    cdc.NewCdcActiveRoutine(),
		watermarkUpdater: updater,
		cnUUID:           "test-cn",
		runningReaders:   &sync.Map{},
		spec: &task.CreateCdcDetails{
			TaskId:   key.TaskId,
			TaskName: "task-claim-loss",
			Accounts: []*task.Account{{Id: key.AccountId}},
		},
		stateMachine: NewExecutorStateMachine(),
		holdCh:       make(chan int, 1),
	}
	require.NoError(t, executor.stateMachine.Transition(TransitionStart))
	require.NoError(t, executor.stateMachine.Transition(TransitionStartSuccess))

	require.NoError(t, executor.CancelWithoutWatermarkCleanup())
	require.Equal(t, StateCancelled, executor.stateMachine.State())
	got, err := updater.GetFromCache(context.Background(), &key)
	require.NoError(t, err)
	require.Equal(t, watermark, got)
	for _, sql := range capture.capturedExecSQLs() {
		require.NotEqual(t, cdc.CDCSQLBuilder.DeleteWatermarkSQL(key.AccountId, key.TaskId), sql)
	}
}

func TestCdcTaskClaimLossDelayedCancelPreservesReplacementWatermark(t *testing.T) {
	catalog := &claimLossWatermarkCatalog{}
	updater := cdc.NewCDCWatermarkUpdater(
		t.Name(), catalog,
		cdc.WithCronJobInterval(time.Hour),
	)
	updater.Start(context.Background())
	defer updater.Stop()

	key := &cdc.WatermarkKey{
		AccountId: 1,
		TaskId:    "task-claim-takeover",
		DBName:    "db",
		TableName: "table",
	}
	start := types.BuildTS(10, 1)
	replacement := types.BuildTS(20, 2)
	var ownerA, ownerB, ownerC *cdc.OwnerFence

	var claimMu sync.Mutex
	var durableClaim task.DaemonTask
	service := &testTaskService{}
	service.heartbeatDaemonTaskFn = func(ctx context.Context, claim task.DaemonTask) error {
		claimMu.Lock()
		current := durableClaim
		claimMu.Unlock()
		if current.TaskRunner != claim.TaskRunner || !current.LastRun.Equal(claim.LastRun) {
			return moerr.NewInvalidTask(ctx, claim.TaskRunner, claim.ID)
		}
		return nil
	}

	newExecutor := func(taskID, runner string, lastRun time.Time) (*CDCTaskExecutor, task.DaemonTask) {
		claim := task.DaemonTask{
			ID:         1,
			TaskRunner: runner,
			LastRun:    lastRun,
			TaskStatus: task.TaskStatus_Running,
			Metadata: task.TaskMetadata{
				Executor: task.TaskCode_InitCdcLosslessStart,
			},
		}
		spec := &task.CreateCdcDetails{
			TaskId:   key.TaskId,
			TaskName: taskID,
			Accounts: []*task.Account{{Id: key.AccountId}},
		}
		exec := NewCDCTaskExecutor(
			nil, zap.NewNop(), nil, spec, runner, nil, nil, nil, nil,
		)
		exec.taskService = service
		exec.watermarkUpdater = updater
		exec.runningReaders = &sync.Map{}
		exec.noFull = true
		exec.setActiveRoutine(cdc.NewCdcActiveRoutine())
		exec.UpdateDaemonTaskClaim(claim)
		require.NoError(t, exec.stateMachine.Transition(TransitionStart))
		require.NoError(t, exec.stateMachine.Transition(TransitionStartSuccess))
		return exec, claim
	}

	// CN A is a real constructed executor whose claim is durably replaced by B.
	// Delay A's shutdown until B has committed its checkpoint, matching the
	// heartbeat/claim-loss ordering that used to delete the replacement row.
	executorA, claimA := newExecutor("executor-a", "cn-a", time.UnixMicro(100))
	claimMu.Lock()
	durableClaim = claimA
	claimMu.Unlock()
	ownerA = executorA.currentDaemonClaimFence()
	ownerCtx := cdc.WithWatermarkOwnerFence(context.Background(), ownerA, 1)
	claimed, _, err := updater.ClaimWatermarkOwner(context.Background(), key, ownerA)
	require.NoError(t, err)
	require.Equal(t, types.BuildTS(0, 0), claimed)
	require.NoError(t, updater.UpdateWatermarkOnly(ownerCtx, key, &start))
	require.NoError(t, updater.ForceFlush(context.Background()))

	aShutdown := make(chan struct{})
	aShutdownDone := make(chan error, 1)
	go func() {
		<-aShutdown
		aShutdownDone <- executorA.CancelWithoutWatermarkCleanup()
	}()

	executorB, claimB := newExecutor("executor-b", "cn-b", time.UnixMicro(200))
	claimMu.Lock()
	durableClaim = claimB
	claimMu.Unlock()
	ownerB = executorB.currentDaemonClaimFence()
	claimed, _, err = updater.ClaimWatermarkOwner(context.Background(), key, ownerB)
	require.NoError(t, err)
	require.Equal(t, start, claimed)
	ownerCtx = cdc.WithWatermarkOwnerFence(context.Background(), ownerB, 1)
	require.NoError(t, updater.UpdateWatermarkOnly(ownerCtx, key, &replacement))
	require.NoError(t, updater.ForceFlush(context.Background()))
	close(aShutdown)
	require.NoError(t, <-aShutdownDone)
	require.Equal(t, StateCancelled, executorA.stateMachine.State())
	require.Equal(t, StateRunning, executorB.stateMachine.State())
	require.Error(t, ownerA.Check(context.Background()), "A must be fenced after B takes over")

	got, generation, err := updater.GetWatermarkProgress(context.Background(), key)
	require.NoError(t, err)
	require.Equal(t, replacement, got)
	require.Equal(t, uint64(1), generation)
	catalog.mu.Lock()
	require.Equal(t, ownerB.GenerationToken(), catalog.ownerGeneration)
	require.False(t, catalog.deleted)
	catalog.mu.Unlock()

	// A fresh executor (CN C) must resume through the real owner-claim path from
	// B's durable progress rather than falling back to the original NoFull
	// creation boundary.  Do not seed executorC.startTs: the value below is the
	// only start point available to a newly constructed executor.
	executorC, claimC := newExecutor("executor-c", "cn-c", time.UnixMicro(300))
	claimMu.Lock()
	durableClaim = claimC
	claimMu.Unlock()
	ownerC = executorC.currentDaemonClaimFence()
	resumed, _, err := updater.ClaimWatermarkOwner(context.Background(), key, ownerC)
	require.NoError(t, err)
	require.Equal(t, replacement, resumed)
}

func TestCdcTaskCancelDrainsInFlightTableCallback(t *testing.T) {
	executor := &CDCTaskExecutor{
		activeRoutine:  cdc.NewCdcActiveRoutine(),
		cnUUID:         "test-cn",
		runningReaders: &sync.Map{},
		spec: &task.CreateCdcDetails{
			TaskId:   "task-callback-drain",
			TaskName: "task-callback-drain",
			Accounts: []*task.Account{{Id: 1}},
		},
		stateMachine: NewExecutorStateMachine(),
		holdCh:       make(chan int, 1),
	}
	require.NoError(t, executor.stateMachine.Transition(TransitionStart))
	require.NoError(t, executor.stateMachine.Transition(TransitionStartSuccess))

	// Hold the production publication lock so the real callback can complete
	// admission but cannot reach its second generation check.
	executor.Lock()
	callbackDone := make(chan error, 1)
	go func() {
		callbackDone <- executor.handleNewTablesForGeneration(
			executor.callbackGeneration.Load(), nil)
	}()
	require.Eventually(t, func() bool {
		executor.callbackMu.Lock()
		defer executor.callbackMu.Unlock()
		return executor.callbackCount == 1
	}, time.Second, time.Millisecond)

	cancelDone := make(chan error, 1)
	go func() {
		cancelDone <- executor.Cancel()
	}()
	require.Eventually(t, func() bool {
		return executor.callbackGeneration.Load() == 1
	}, time.Second, time.Millisecond)
	select {
	case err := <-cancelDone:
		require.Failf(t, "Cancel returned before callback drain", "err: %v", err)
	default:
	}

	executor.Unlock()
	require.NoError(t, <-callbackDone)
	require.NoError(t, <-cancelDone)
	require.Equal(t, StateCancelled, executor.stateMachine.State())
}

func TestCdcTaskPauseDrainsInFlightTableCallback(t *testing.T) {
	executor := &CDCTaskExecutor{
		activeRoutine:  cdc.NewCdcActiveRoutine(),
		cnUUID:         "test-cn",
		runningReaders: &sync.Map{},
		spec: &task.CreateCdcDetails{
			TaskId:   "task-pause-callback-drain",
			TaskName: "task-pause-callback-drain",
			Accounts: []*task.Account{{Id: 1}},
		},
		stateMachine: NewExecutorStateMachine(),
		holdCh:       make(chan int, 1),
	}
	require.NoError(t, executor.stateMachine.Transition(TransitionStart))
	require.NoError(t, executor.stateMachine.Transition(TransitionStartSuccess))

	// Hold the publication lock after admission. Pause must not take its reader
	// snapshot, publish Paused, or release the old generation until this real
	// callback has observed the generation fence and exited.
	executor.Lock()
	callbackDone := make(chan error, 1)
	go func() {
		callbackDone <- executor.handleNewTablesForGeneration(
			executor.callbackGeneration.Load(), nil)
	}()
	require.Eventually(t, func() bool {
		executor.callbackMu.Lock()
		defer executor.callbackMu.Unlock()
		return executor.callbackCount == 1
	}, time.Second, time.Millisecond)

	pauseDone := make(chan error, 1)
	go func() {
		pauseDone <- executor.Pause()
	}()
	require.Eventually(t, func() bool {
		return executor.callbackGeneration.Load() == 1 &&
			executor.stateMachine.State() == StatePausing
	}, time.Second, time.Millisecond)
	select {
	case err := <-pauseDone:
		require.Failf(t, "Pause returned before callback drain", "err: %v", err)
	default:
	}

	executor.Unlock()
	require.NoError(t, <-callbackDone)
	require.NoError(t, <-pauseDone)
	require.Equal(t, StatePaused, executor.stateMachine.State())
}

func TestCdcTaskCancelFromPausingStillStopsReaders(t *testing.T) {
	var closeCalls atomic.Int32
	var waitCalls atomic.Int32
	executor := &CDCTaskExecutor{
		activeRoutine: cdc.NewCdcActiveRoutine(),
		cnUUID:        "test-cn",
		spec: &task.CreateCdcDetails{
			TaskId:   "task-cancel-pausing-reader",
			TaskName: "task-cancel-pausing-reader",
			Accounts: []*task.Account{{Id: 1}},
		},
		runningReaders: &sync.Map{},
		stateMachine:   NewExecutorStateMachine(),
		holdCh:         make(chan int, 1),
	}
	executor.runningReaders.Store("db.table", &mockChangeReader{
		info:       &cdc.DbTableInfo{HasUserPrimaryKey: true, SourceDbName: "db", SourceTblName: "table"},
		closeCalls: &closeCalls,
		waitCalls:  &waitCalls,
	})
	require.NoError(t, executor.stateMachine.Transition(TransitionStart))
	require.NoError(t, executor.stateMachine.Transition(TransitionStartSuccess))
	require.NoError(t, executor.stateMachine.Transition(TransitionPause))

	require.NoError(t, executor.Cancel())
	require.Equal(t, StateCancelled, executor.stateMachine.State())
	require.Equal(t, int32(1), closeCalls.Load())
	require.Equal(t, int32(1), waitCalls.Load())
	_, exists := executor.runningReaders.Load("db.table")
	require.False(t, exists)
}

func TestCdcTaskStopAllReadersRetainsEarlierIncompleteOwner(t *testing.T) {
	// Exercise the real lifecycle timeout using the standard virtual clock.
	synctest.Test(t, func(t *testing.T) {
		previous := make(chan struct{})
		executor := &CDCTaskExecutor{
			spec: &task.CreateCdcDetails{
				TaskId: "task-reader-owner",
			},
			runningReaders: &sync.Map{},
		}
		executor.setReaderShutdownCompletion(previous)

		allStopped, allDone := executor.stopAllReaders()
		require.False(t, allStopped)
		select {
		case <-allDone:
			t.Fatal("a later empty snapshot must not hide an earlier reader still stopping")
		default:
		}

		close(previous)
		synctest.Wait()
		require.True(t, completionReady(allDone))
	})
}

func TestCdcTaskStopAllReadersReportsImmediateCompletion(t *testing.T) {
	executor := &CDCTaskExecutor{
		spec:           &task.CreateCdcDetails{TaskId: "task-no-readers"},
		runningReaders: &sync.Map{},
	}

	allStopped, allDone := executor.stopAllReaders()
	require.True(t, allStopped)
	require.True(t, completionReady(allDone))
}

func TestCdcPauseRetriesAfterReaderStopTimeout(t *testing.T) {
	for _, finish := range []string{"retry", "cancel"} {
		t.Run(finish, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				runningGauge := v2.CdcTaskTotalGauge.WithLabelValues("running")
				pausedGauge := v2.CdcTaskTotalGauge.WithLabelValues("paused")
				runningBefore := readFrontendGaugeValue(t, runningGauge)
				pausedBefore := readFrontendGaugeValue(t, pausedGauge)
				defer runningGauge.Set(runningBefore)
				defer pausedGauge.Set(pausedBefore)
				// This fixture enters Running directly instead of calling Start.
				runningGauge.Inc()
				readerDone := make(chan struct{})
				var release sync.Once
				defer release.Do(func() { close(readerDone) })
				exec := &CDCTaskExecutor{
					activeRoutine:  cdc.NewCdcActiveRoutine(),
					runningReaders: &sync.Map{},
					spec: &task.CreateCdcDetails{
						TaskId: "pause-slow-reader", TaskName: "pause-slow-reader",
						Accounts: []*task.Account{{Id: 1}},
					},
					stateMachine: NewExecutorStateMachine(),
					holdCh:       make(chan int, 1),
				}
				exec.runningReaders.Store("db.table", &mockChangeReader{
					info: &cdc.DbTableInfo{HasUserPrimaryKey: true, SourceDbName: "db", SourceTblName: "table"}, waitCh: readerDone,
				})
				require.NoError(t, exec.stateMachine.Transition(TransitionStart))
				require.NoError(t, exec.stateMachine.Transition(TransitionStartSuccess))
				require.ErrorContains(t, exec.Pause(), "waiting for readers to stop")
				require.Equal(t, StatePausing, exec.stateMachine.State())
				require.Equal(t, runningBefore, readFrontendGaugeValue(t, runningGauge))
				select {
				case <-exec.holdCh:
					t.Fatal("pause released the executor before its reader stopped")
				default:
				}
				release.Do(func() { close(readerDone) })
				synctest.Wait()
				if finish == "cancel" {
					require.NoError(t, exec.Cancel())
					require.Equal(t, StateCancelled, exec.stateMachine.State())
					require.Equal(t, runningBefore, readFrontendGaugeValue(t, runningGauge))
					require.Equal(t, pausedBefore, readFrontendGaugeValue(t, pausedGauge))
					return
				}
				require.NoError(t, exec.Pause())
				require.Equal(t, StatePaused, exec.stateMachine.State())
				require.Equal(t, runningBefore, readFrontendGaugeValue(t, runningGauge))
				require.Equal(t, pausedBefore+1, readFrontendGaugeValue(t, pausedGauge))
				select {
				case <-exec.holdCh:
				default:
					t.Fatal("successful pause did not release the executor")
				}
			})
		})
	}
}

func TestCdcTaskReaderShutdownDoesNotHideLaterPublication(t *testing.T) {
	oldReaderDone := make(chan struct{})
	var oldCloseCalls atomic.Int32
	var lateCloseCalls atomic.Int32
	executor := &CDCTaskExecutor{
		spec:           &task.CreateCdcDetails{TaskId: "task-reader-publication-race"},
		runningReaders: &sync.Map{},
	}
	oldReader := &mockChangeReader{
		info:       &cdc.DbTableInfo{HasUserPrimaryKey: true, SourceDbName: "db", SourceTblName: "table"},
		waitCh:     oldReaderDone,
		closeCalls: &oldCloseCalls,
	}
	lateReader := &mockChangeReader{
		info:       &cdc.DbTableInfo{HasUserPrimaryKey: true, SourceDbName: "db", SourceTblName: "table"},
		closeCalls: &lateCloseCalls,
	}
	executor.runningReaders.Store("db.table", oldReader)

	allDone, count := executor.initiateReaderShutdown()
	require.Equal(t, 1, count)
	require.Eventually(t, func() bool { return oldCloseCalls.Load() == 1 }, time.Second, time.Millisecond)
	repeatedDone, repeatedCount := executor.initiateReaderShutdown()
	require.Zero(t, repeatedCount)
	require.Equal(t, allDone, repeatedDone)
	require.False(t, completionReady(repeatedDone))
	require.Equal(t, int32(1), oldCloseCalls.Load())

	// Model a callback admitted before the lifecycle fence publishing a successor
	// after the first reader snapshot. Completion of the older reader must not
	// delete this newer instance from the shared ownership map.
	_, loaded := executor.runningReaders.LoadOrStore("db.table", lateReader)
	require.False(t, loaded)
	close(oldReaderDone)
	require.Eventually(t, func() bool { return completionReady(allDone) }, time.Second, time.Millisecond)

	actual, ok := executor.runningReaders.Load("db.table")
	require.True(t, ok)
	require.Same(t, lateReader, actual)
	require.Zero(t, lateCloseCalls.Load())

	allStopped, lateDone := executor.stopAllReaders()
	require.True(t, allStopped)
	require.True(t, completionReady(lateDone))
	require.Equal(t, int32(1), lateCloseCalls.Load())
	_, ok = executor.runningReaders.Load("db.table")
	require.False(t, ok)
}

func TestCdcTaskRecoveryRejectsIncompletePreviousReaderGeneration(t *testing.T) {
	for _, tc := range []struct {
		name   string
		action func(*CDCTaskExecutor) error
	}{
		{name: "resume", action: func(exec *CDCTaskExecutor) error { return exec.Resume() }},
		{name: "restart", action: func(exec *CDCTaskExecutor) error { return exec.Restart() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			readerDone := make(chan struct{})
			executor := &CDCTaskExecutor{
				spec: &task.CreateCdcDetails{
					TaskId:   "task-incomplete-reader-generation",
					TaskName: "task-incomplete-reader-generation",
					Accounts: []*task.Account{{Id: 1}},
				},
				stateMachine: NewExecutorStateMachine(),
			}
			require.NoError(t, executor.stateMachine.Transition(TransitionStart))
			require.NoError(t, executor.stateMachine.Transition(TransitionStartSuccess))
			require.NoError(t, executor.stateMachine.Transition(TransitionPause))
			require.NoError(t, executor.stateMachine.Transition(TransitionPauseComplete))
			executor.setReaderShutdownCompletion(readerDone)

			err := tc.action(executor)
			require.ErrorContains(t, err, "previous CDC reader generation is still stopping")
			require.Equal(t, StatePaused, executor.stateMachine.State())
			close(readerDone)
		})
	}
}

func TestCdcTaskRestartCallbackDrainTimeoutRestoresRetryableState(t *testing.T) {
	callbackDone := make(chan struct{})
	readerDone := make(chan struct{})
	var releaseReaderOnce sync.Once
	releaseReader := func() { releaseReaderOnce.Do(func() { close(readerDone) }) }
	t.Cleanup(releaseReader)
	executor := &CDCTaskExecutor{
		activeRoutine: cdc.NewCdcActiveRoutine(),
		cnUUID:        "test-cn",
		spec: &task.CreateCdcDetails{
			TaskId:   "task-restart-callback-timeout",
			TaskName: "task-restart-callback-timeout",
		},
		runningReaders:        &sync.Map{},
		stateMachine:          NewExecutorStateMachine(),
		holdCh:                make(chan int, 1),
		callbackDone:          callbackDone,
		callbackCount:         1,
		restartStartupTimeout: 20 * time.Millisecond,
	}
	executor.runningReaders.Store("db.table", &mockChangeReader{
		info:   &cdc.DbTableInfo{HasUserPrimaryKey: true, SourceDbName: "db", SourceTblName: "table"},
		waitCh: readerDone,
	})
	require.NoError(t, executor.stateMachine.Transition(TransitionStart))
	require.NoError(t, executor.stateMachine.Transition(TransitionStartSuccess))

	err := executor.Restart()
	require.ErrorContains(t, err, "timed out waiting for table detector callbacks")
	require.Equal(t, StateFailed, executor.stateMachine.State())
	require.True(t, executor.stateMachine.CanTransition(TransitionRestart),
		"the durable restart retry owner must be able to retry locally")
	close(callbackDone)

	err = executor.Restart()
	require.ErrorContains(t, err, "previous CDC reader generation is still stopping")
	require.Equal(t, StateFailed, executor.stateMachine.State())
	releaseReader()
	require.Eventually(t, func() bool {
		return completionReady(executor.readerShutdownCompletion())
	}, time.Second, time.Millisecond)
}

func TestCdcTaskReclaimDeletedWatermarkStopsReaderPublishedAfterFirstSnapshot(t *testing.T) {
	updater := cdc.NewCDCWatermarkUpdater(t.Name(), nil)
	const taskID = "task-late-reader-reclaim"
	updater.MarkTaskDeleted(taskID)

	var closeCalls atomic.Int32
	var waitCalls atomic.Int32
	callbacksDone := make(chan struct{})
	earlierReadersDone := closedChan()
	executor := &CDCTaskExecutor{
		watermarkUpdater: updater,
		spec: &task.CreateCdcDetails{
			TaskId: taskID,
		},
		runningReaders: &sync.Map{},
	}
	executor.reclaimDeletedWatermark(taskID, callbacksDone, earlierReadersDone)
	key := &cdc.WatermarkKey{AccountId: 1, TaskId: taskID, DBName: "db", TableName: "table"}
	watermark := types.BuildTS(1, 1)
	require.NoError(t, updater.UpdateWatermarkOnly(context.Background(), key, &watermark))
	_, err := updater.GetFromCache(context.Background(), key)
	require.ErrorIs(t, err, cdc.ErrNoWatermarkFound)

	// A callback admitted before the generation fence publishes only after
	// Cancel's bounded first snapshot. Closing callbacksDone models the real
	// RegistrationDone -> callback completion ordering.
	executor.runningReaders.Store("db.table", &mockChangeReader{
		info:       &cdc.DbTableInfo{HasUserPrimaryKey: true, SourceDbName: "db", SourceTblName: "table"},
		closeCalls: &closeCalls,
		waitCalls:  &waitCalls,
	})
	close(callbacksDone)

	require.Eventually(t, func() bool {
		if closeCalls.Load() != 1 || waitCalls.Load() != 1 {
			return false
		}
		if updateErr := updater.UpdateWatermarkOnly(context.Background(), key, &watermark); updateErr != nil {
			return false
		}
		_, cacheErr := updater.GetFromCache(context.Background(), key)
		return cacheErr == nil
	}, time.Second, time.Millisecond)
	_, exists := executor.runningReaders.Load("db.table")
	require.False(t, exists)
}

func TestCdcTask_retrieveCdcTask(t *testing.T) {
	fault.EnableDomain(fault.DomainFrontend)
	type fields struct {
		logger               *zap.Logger
		ie                   ie.InternalExecutor
		cnUUID               string
		cnTxnClient          client.TxnClient
		cnEngine             engine.Engine
		fileService          fileservice.FileService
		cdcTask              *task.CreateCdcDetails
		mp                   *mpool.MPool
		packerPool           *fileservice.Pool[*types.Packer]
		sinkUri              cdc.UriInfo
		tables               cdc.PatternTuples
		exclude              *regexp.Regexp
		startTs              types.TS
		noFull               bool
		activeRoutine        *cdc.ActiveRoutine
		sunkWatermarkUpdater *cdc.CDCWatermarkUpdater
	}
	type args struct {
		ctx context.Context
	}

	t.Cleanup(gostub.Stub(&cdc.AesKey, strings.Repeat("s", 32)).Reset)
	dataKey := strings.Repeat("d", 32)
	keyEncryptionKey := strings.Repeat("k", 32)
	t.Cleanup(gostub.Stub(&getGlobalPuWrapper, func(string) *config.ParameterUnit {
		return &config.ParameterUnit{SV: &config.FrontendParameters{KeyEncryptionKey: keyEncryptionKey}}
	}).Reset)
	wrappedKey, err := cdc.AesCFBEncodeWithKey([]byte(dataKey), []byte(keyEncryptionKey))
	require.NoError(t, err)
	keySQL := cdc.CDCSQLBuilder.GetDataKeySQL(uint64(catalog.System_Account), cdc.InitKeyId)

	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	expectDataKey := func() {
		mock.ExpectQuery(regexp.QuoteMeta(keySQL)).
			WillReturnRows(sqlmock.NewRows([]string{"encrypted_key"}).AddRow(wrappedKey))
	}

	targetGuardErr := error(&gomysql.MySQLError{Number: moerr.ER_SP_DOES_NOT_EXIST})
	var targetMocks []sqlmock.Sqlmock
	stubOpenDbConn := gostub.Stub(&cdc.OpenDbConn, func(_ context.Context, _, _, _ string, _ int, _ string) (*sql.DB, error) {
		targetDB, targetMock, dbErr := sqlmock.New()
		if dbErr != nil {
			return nil, dbErr
		}
		targetMock.ExpectBegin()
		probe := targetMock.ExpectExec(regexp.QuoteMeta("CALL mo_cdc_target_guard_capability()"))
		if targetGuardErr != nil {
			probe.WillReturnError(targetGuardErr)
		} else {
			probe.WillReturnResult(sqlmock.NewResult(0, 0))
		}
		targetMock.ExpectRollback()
		targetMock.ExpectClose()
		targetMocks = append(targetMocks, targetMock)
		return targetDB, nil
	})
	defer stubOpenDbConn.Reset()

	sqlx := "SELECT sink_uri, sink_type, sink_password, tables, filters, start_ts, end_ts, no_full, additional_config FROM mo_catalog.mo_cdc_task WHERE account_id = .* AND task_id =.*"
	sinkUri, err := cdc.JsonEncode(&cdc.UriInfo{
		User: "root",
		Ip:   "127.0.0.1",
		Port: 3306,
	})
	assert.NoError(t, err)
	pwd, err := cdc.AesCFBEncodeWithKey([]byte("111"), []byte(dataKey))
	assert.NoError(t, err)
	tables, err := cdc.JsonEncode(cdc.PatternTuples{ //tables
		Pts: []*cdc.PatternTuple{
			{
				Source: cdc.PatternTable{
					Database: "db1",
					Table:    "t1",
				},
			},
		},
	},
	)
	assert.NoError(t, err)
	filters, err := cdc.JsonEncode(cdc.PatternTuples{})
	assert.NoError(t, err)

	mock.ExpectQuery(sqlx).WillReturnRows(sqlmock.NewRows(
		[]string{
			"sink_uri",
			"sink_type",
			"sink_password",
			"tables",
			"filters",
			"start_ts",
			"end_ts",
			"no_full",
			"additional_config",
		},
	).AddRow(
		sinkUri,
		cdc.CDCSinkType_MySQL,
		pwd,
		tables,
		filters,
		"2006-01-02T15:04:05-07:00",
		"2006-01-02T15:04:05-07:00",
		true,
		fmt.Sprintf(
			"{\"InitSnapshotSplitTxn\": false,\"%s\":\"%s\",\"%s\":\"%s\"}",
			cdc.CDCTaskExtraOptions_InitialSnapshotProtocol,
			cdc.CDCInitialSnapshotProtocolStableEpoch,
			cdc.CDCTaskExtraOptions_GenerationProtocol,
			cdc.CDCGenerationAwareProtocolV2,
		),
	),
	)

	genIdx := func(s string) int {
		if s == keySQL {
			return mSqlIdx5
		}
		mSqlx, err := regexp.MatchString(sqlx, s)
		assert.NoError(t, err)

		if mSqlx {
			return mSqlIdx50
		}
		return -1
	}

	tie := &testIE{
		db:     db,
		genIdx: genIdx,
	}
	expectDataKey()
	mock.ExpectQuery(regexp.QuoteMeta("SELECT pending_source_table_id, target_identity FROM mo_catalog.mo_cdc_watermark LIMIT 0")).
		WillReturnRows(sqlmock.NewRows([]string{"pending_source_table_id", "target_identity"}))

	tests := []struct {
		name    string
		fields  fields
		args    args
		wantErr assert.ErrorAssertionFunc
	}{
		{
			name: "t1",
			fields: fields{
				cdcTask: &task.CreateCdcDetails{
					TaskId: "taskID_1",
					Accounts: []*task.Account{
						{
							Id:   0,
							Name: "sys",
						},
					},
				},
				ie: tie,
			},
			args: args{
				ctx: context.Background(),
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			executor := &CDCTaskExecutor{
				logger:           tt.fields.logger,
				ie:               tt.fields.ie,
				cnUUID:           tt.fields.cnUUID,
				cnTxnClient:      tt.fields.cnTxnClient,
				cnEngine:         tt.fields.cnEngine,
				fileService:      tt.fields.fileService,
				spec:             tt.fields.cdcTask,
				mp:               tt.fields.mp,
				packerPool:       tt.fields.packerPool,
				sinkUri:          tt.fields.sinkUri,
				tables:           tt.fields.tables,
				exclude:          tt.fields.exclude,
				startTs:          tt.fields.startTs,
				noFull:           tt.fields.noFull,
				activeRoutine:    tt.fields.activeRoutine,
				watermarkUpdater: tt.fields.sunkWatermarkUpdater,
			}
			err := executor.retrieveCdcTask(tt.args.ctx)
			assert.NoError(t, err, fmt.Sprintf("retrieveCdcTask(%v)", tt.args.ctx))
			require.Equal(t, cdc.CDCSinkType_MySQL, executor.sinkUri.SinkTyp)
			require.Equal(t, "111", executor.sinkUri.Password)
		})
	}

	// A mysql URI uses MatrixOne's existing guarded protocol only when the
	// target positively proves that capability. The first retrieval above
	// exercises the genuine-MySQL fallback through MySQL error 1305.
	targetGuardErr = nil
	mock.ExpectQuery(sqlx).WillReturnRows(sqlmock.NewRows(
		[]string{"sink_uri", "sink_type", "sink_password", "tables", "filters", "start_ts", "end_ts", "no_full", "additional_config"},
	).AddRow(
		sinkUri, cdc.CDCSinkType_MySQL, pwd, tables, filters,
		"2006-01-02T15:04:05-07:00", "2006-01-02T15:04:05-07:00", true,
		fmt.Sprintf("{\"InitSnapshotSplitTxn\": false,\"%s\":\"%s\",\"%s\":\"%s\"}",
			cdc.CDCTaskExtraOptions_InitialSnapshotProtocol, cdc.CDCInitialSnapshotProtocolStableEpoch,
			cdc.CDCTaskExtraOptions_GenerationProtocol, cdc.CDCGenerationAwareProtocolV2),
	))
	expectDataKey()
	mock.ExpectQuery(regexp.QuoteMeta("SELECT pending_source_table_id, target_identity FROM mo_catalog.mo_cdc_watermark LIMIT 0")).
		WillReturnRows(sqlmock.NewRows([]string{"pending_source_table_id", "target_identity"}))
	matrixOneTarget := &CDCTaskExecutor{ie: tie, spec: &task.CreateCdcDetails{
		TaskId: "taskID_matrixone", Accounts: []*task.Account{{Id: 0, Name: "sys"}},
	}}
	require.NoError(t, matrixOneTarget.retrieveCdcTask(context.Background()))
	require.Equal(t, cdc.CDCSinkType_MO, matrixOneTarget.sinkUri.SinkTyp)
	require.Equal(t, "111", matrixOneTarget.sinkUri.Password)
	require.Len(t, targetMocks, 2)
	for _, targetMock := range targetMocks {
		require.NoError(t, targetMock.ExpectationsWereMet())
	}

	// Legacy persisted tasks must fail closed before the capability probe.
	mock.ExpectQuery(sqlx).WillReturnRows(sqlmock.NewRows(
		[]string{"sink_uri", "sink_type", "sink_password", "tables", "filters", "start_ts", "end_ts", "no_full", "additional_config"},
	).AddRow(
		sinkUri, cdc.CDCSinkType_MySQL, pwd, tables, filters,
		"2006-01-02T15:04:05-07:00", "2006-01-02T15:04:05-07:00", true,
		fmt.Sprintf("{\"%s\":\"%s\"}", cdc.CDCTaskExtraOptions_InitialSnapshotProtocol, cdc.CDCInitialSnapshotProtocolStableEpoch),
	))
	legacy := &CDCTaskExecutor{ie: tie, spec: &task.CreateCdcDetails{
		TaskId: "taskID_legacy", Accounts: []*task.Account{{Id: 0, Name: "sys"}},
	}}
	expectDataKey()
	require.ErrorContains(t, legacy.retrieveCdcTask(context.Background()), "no durable target identity")
}

func Test_execFrontend(t *testing.T) {
	pu := config.ParameterUnit{}
	setPu("", &pu)

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ses := newTestSession(t, ctrl)
	defer ses.Close()

	ses.GetTxnCompileCtx().execCtx = &ExecCtx{
		reqCtx: context.Background(),
	}

	stmts := []tree.Statement{
		&tree.CreateCDC{},
		&tree.PauseCDC{},
		&tree.DropCDC{},
		&tree.RestartCDC{},
		&tree.ResumeCDC{},
		&tree.ShowCDC{},
	}

	txnOpStub := gostub.Stub(&cdc.GetTxnOp,
		func(ctx context.Context, cnEngine engine.Engine, cnTxnClient client.TxnClient, info string) (client.TxnOperator, error) {
			return nil, moerr.NewInternalError(ctx, "error")
		})
	defer txnOpStub.Reset()

	for _, stmt := range stmts {
		ses.GetTxnCompileCtx().execCtx.stmt = stmt
		_, err := execInFrontend(ses, ses.GetTxnCompileCtx().execCtx)
		assert.Error(t, err)
	}

}

func Test_getSqlForGetTask(t *testing.T) {
	type args struct {
		accountId uint64
		all       bool
		taskName  string
	}
	tests := []struct {
		name string
		args args
		want string
	}{
		{
			name: "t1",
			args: args{
				accountId: 0,
				all:       true,
				taskName:  "",
			},
			want: "SELECT task_id, task_name, source_uri, sink_uri, state, err_msg FROM mo_catalog.mo_cdc_task WHERE account_id = 0",
		},
		{
			name: "t2",
			args: args{
				accountId: 0,
				all:       false,
				taskName:  "task1",
			},
			want: "SELECT task_id, task_name, source_uri, sink_uri, state, err_msg FROM mo_catalog.mo_cdc_task WHERE account_id = 0 AND task_name = 'task1'",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equalf(
				t,
				tt.want,
				cdc.CDCSQLBuilder.ShowTaskSQL(tt.args.accountId, tt.args.all, tt.args.taskName),
				"getSqlForGetTask(%v, %v, %v)",
				tt.args.accountId,
				tt.args.all,
				tt.args.taskName,
			)
		})
	}
}

func TestCDCControlRejectsPartialTaskKeyRead(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	defer db.Close()
	readErr := errors.New("task key read interrupted")
	rows := sqlmock.NewRows([]string{"task_id"}).AddRow("first").AddRow("second").RowError(1, readErr)
	mock.ExpectQuery(cdc.CDCSQLBuilder.GetTaskIdSQL(7, "")).WillReturnRows(rows)
	keys := make(map[taskservice.CDCTaskKey]struct{})
	_, err = onPreUpdateCDCTasks(context.Background(), task.TaskStatus_PauseRequested, keys, db, 7, "", false)
	require.ErrorIs(t, err, readErr)
	require.Len(t, keys, 1)
	require.NoError(t, mock.ExpectationsWereMet())
}

type cdcNoopUpdateService struct{ taskservice.TaskService }

func (cdcNoopUpdateService) UpdateCDCTask(context.Context, task.TaskStatus,
	func(context.Context, task.TaskStatus, map[taskservice.CDCTaskKey]struct{}, taskservice.SqlExecutor) (int, error),
	...taskservice.Condition) (int, error) {
	return 0, nil
}

func TestCDCControlConcurrentTaskServicePublication(t *testing.T) {
	service := t.Name()
	InitServerLevelVars(service)
	t.Cleanup(func() { serverVarsMap.Delete(service) })
	pu := &config.ParameterUnit{}
	setPu(service, pu)
	first, second := &cdcNoopUpdateService{}, &cdcNoopUpdateService{}
	pu.SetTaskService(first)
	started, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		close(started)
		for i := 0; i < 100; i++ {
			pu.SetTaskService(first)
			pu.SetTaskService(second)
		}
	}()
	<-started
	defer func() { <-done }()
	for i := 0; i < 100; i++ {
		require.NoError(t, doUpdateCDCTask(context.Background(), task.TaskStatus_PauseRequested, 1, "task", false, service))
	}
}

var _ ie.InternalExecutor = &mockIe{}
var _ ie.InternalExecutorWithStatus = &captureCDCExecutor{}

type captureCDCExecutor struct {
	mu                 sync.Mutex
	execSQLs           []string
	tableErrorsCleared bool
}

func (e *captureCDCExecutor) Exec(ctx context.Context, s string, options ie.SessionOverrideOptions) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.execSQLs = append(e.execSQLs, s)
	if regexp.MustCompile("UPDATE `mo_catalog`.`mo_cdc_watermark` SET err_msg = ''").MatchString(s) {
		e.tableErrorsCleared = true
	}
	return nil
}

func (e *captureCDCExecutor) ExecWithStatus(ctx context.Context, s string, options ie.SessionOverrideOptions) (ie.InternalExecStatus, error) {
	return ie.InternalExecStatus{AffectedRows: 1}, e.Exec(ctx, s, options)
}

func (*captureCDCExecutor) Query(ctx context.Context, s string, options ie.SessionOverrideOptions) ie.InternalExecResult {
	return &mockIeResult{}
}

func (*captureCDCExecutor) ApplySessionOverride(options ie.SessionOverrideOptions) {}

func (e *captureCDCExecutor) tableErrorsAreCleared() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.tableErrorsCleared
}

func (e *captureCDCExecutor) capturedExecSQLs() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	sqls := make([]string, len(e.execSQLs))
	copy(sqls, e.execSQLs)
	return sqls
}

func readFrontendGaugeValue(t *testing.T, gauge prometheus.Gauge) float64 {
	t.Helper()
	var metric dto.Metric
	require.NoError(t, gauge.Write(&metric))
	return metric.GetGauge().GetValue()
}

type mockIe struct {
	cnt int
}

func (*mockIe) Exec(ctx context.Context, s string, options ie.SessionOverrideOptions) error {
	//TODO implement me
	panic("implement me")
}

func (e *mockIe) Query(ctx context.Context, s string, options ie.SessionOverrideOptions) ie.InternalExecResult {
	e.cnt += 1

	if e.cnt == 1 {
		return &mockIeResult{
			err:      nil,
			rowCount: 1,
		}
	} else if e.cnt == 2 {
		return &mockIeResult{
			err:      nil,
			rowCount: 0,
		}
	} else if e.cnt == 3 {
		return &mockIeResult{
			err: moerr.NewInternalErrorNoCtx(""),
		}
	}
	return &mockIeResult{
		err:       nil,
		rowCount:  1,
		returnErr: true,
	}
}

func (*mockIe) ApplySessionOverride(options ie.SessionOverrideOptions) {
	//TODO implement me
	panic("implement me")
}

var _ ie.InternalExecResult = &mockIeResult{}

type mockIeResult struct {
	err       error
	rowCount  uint64
	returnErr bool
}

func (r *mockIeResult) Error() error {
	return r.err
}

func (*mockIeResult) ColumnCount() uint64 {
	//TODO implement me
	panic("implement me")
}

func (*mockIeResult) Column(ctx context.Context, u uint64) (string, uint8, bool, error) {
	//TODO implement me
	panic("implement me")
}

func (r *mockIeResult) RowCount() uint64 {
	return r.rowCount
}

func (*mockIeResult) Row(ctx context.Context, u uint64) ([]interface{}, error) {
	//TODO implement me
	panic("implement me")
}

func (*mockIeResult) Value(ctx context.Context, u uint64, u2 uint64) (interface{}, error) {
	//TODO implement me
	panic("implement me")
}

func (*mockIeResult) GetUint64(ctx context.Context, u uint64, u2 uint64) (uint64, error) {
	//TODO implement me
	panic("implement me")
}

func (*mockIeResult) GetFloat64(ctx context.Context, u uint64, u2 uint64) (float64, error) {
	//TODO implement me
	panic("implement me")
}

func (r *mockIeResult) GetString(ctx context.Context, u uint64, u2 uint64) (string, error) {
	if r.returnErr {
		return "", moerr.NewInternalErrorNoCtx("")
	}
	return "", nil
}

func TestTaskExecutor_loadTaskDataKey(t *testing.T) {
	mie := &mockIe{}
	taskExecutor := &CDCTaskExecutor{
		ie: mie,
	}

	decryptStub := gostub.Stub(&cdc.AesCFBDecodeWithKey, func(context.Context, string, []byte) (string, error) {
		return "aesKey", nil
	})
	defer decryptStub.Reset()

	getGlobalPuStub := gostub.Stub(&getGlobalPuWrapper, func(string) *config.ParameterUnit {
		return &config.ParameterUnit{
			SV: &config.FrontendParameters{
				KeyEncryptionKey: "kek",
			},
		}
	})
	defer getGlobalPuStub.Reset()

	key, err := taskExecutor.loadTaskDataKey(context.Background())
	assert.NoError(t, err)
	assert.Equal(t, "aesKey", key)

	_, err = taskExecutor.loadTaskDataKey(context.Background())
	assert.Error(t, err)

	_, err = taskExecutor.loadTaskDataKey(context.Background())
	assert.Error(t, err)

	_, err = taskExecutor.loadTaskDataKey(context.Background())
	assert.Error(t, err)
}

func TestCdcTask_handleNewTables(t *testing.T) {
	stub1 := gostub.Stub(&cdc.GetTxnOp, func(context.Context, engine.Engine, client.TxnClient, string) (client.TxnOperator, error) {
		return nil, nil
	})
	defer stub1.Reset()

	stub2 := gostub.Stub(&cdc.FinishTxnOp, func(context.Context, error, client.TxnOperator, engine.Engine) {})
	defer stub2.Reset()

	// Setup CDC test stubs for TableChangeStream
	cdcStubs := setupCDCTestStubs(t)
	defer func() {
		for _, s := range cdcStubs {
			s.Reset()
		}
	}()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()

	cdcTask := &CDCTaskExecutor{
		spec: &task.CreateCdcDetails{
			Accounts: []*task.Account{{Id: 0}},
		},
		tables: cdc.PatternTuples{
			Pts: []*cdc.PatternTuple{
				{
					Source: cdc.PatternTable{
						Database: "db1",
						Table:    cdc.CDCPitrGranularity_All,
					},
				},
			},
		},
		exclude:        regexp.MustCompile("db1.tb1"),
		cnEngine:       eng,
		runningReaders: &sync.Map{},
	}

	mp := map[uint32]cdc.TblMap{
		0: {
			"db1.tb1": &cdc.DbTableInfo{HasUserPrimaryKey: true},
			"db2.tb1": &cdc.DbTableInfo{HasUserPrimaryKey: true},
		},
	}
	cdcTask.handleNewTables(mp)
}

func TestCdcTask_handleNewTables_addpipeline(t *testing.T) {
	stub1 := gostub.Stub(&cdc.GetTxnOp, func(context.Context, engine.Engine, client.TxnClient, string) (client.TxnOperator, error) {
		return nil, nil
	})
	defer stub1.Reset()

	stub2 := gostub.Stub(&cdc.FinishTxnOp, func(context.Context, error, client.TxnOperator, engine.Engine) {})
	defer stub2.Reset()

	stub3 := gostub.Stub(&GetTableErrMsg, func(context.Context, uint32, ie.InternalExecutor, string, *cdc.DbTableInfo) (bool, error) {
		return false, nil
	})
	defer stub3.Reset()

	// Setup CDC test stubs for TableChangeStream
	cdcStubs := setupCDCTestStubs(t)
	defer func() {
		for _, s := range cdcStubs {
			s.Reset()
		}
	}()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()

	cdcTask := &CDCTaskExecutor{
		spec: &task.CreateCdcDetails{
			Accounts: []*task.Account{{Id: 0}},
		},
		tables: cdc.PatternTuples{
			Pts: []*cdc.PatternTuple{
				{
					Source: cdc.PatternTable{
						Database: "db1",
						Table:    cdc.CDCPitrGranularity_All,
					},
				},
			},
		},
		exclude:        regexp.MustCompile("db1.tb1"),
		cnEngine:       eng,
		runningReaders: &sync.Map{},
		claimFence: cdc.NewOwnerFenceForGeneration(
			time.UnixMicro(123), func(context.Context) error { return nil }),
	}
	mp := map[uint32]cdc.TblMap{
		0: {
			"db1.tb1": &cdc.DbTableInfo{HasUserPrimaryKey: true},
			"db1.tb2": &cdc.DbTableInfo{HasUserPrimaryKey: true},
		},
	}
	fault.Enable()
	objectio.SimpleInject(objectio.FJ_CDCAddExecErr)
	err := cdcTask.handleNewTables(mp)
	require.Error(t, err)
	fault.Disable()

}

func TestCdcTask_handleNewTables_PermanentTableErrorFailsTask(t *testing.T) {
	stub1 := gostub.Stub(&cdc.GetTxnOp, func(context.Context, engine.Engine, client.TxnClient, string) (client.TxnOperator, error) {
		return nil, nil
	})
	defer stub1.Reset()

	stub2 := gostub.Stub(&cdc.FinishTxnOp, func(context.Context, error, client.TxnOperator, engine.Engine) {})
	defer stub2.Reset()

	stub3 := gostub.Stub(&GetTableErrMsg, func(context.Context, uint32, ie.InternalExecutor, string, *cdc.DbTableInfo) (bool, error) {
		return true, nil
	})
	defer stub3.Reset()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()

	executor := &captureCDCExecutor{}
	cdcTask := &CDCTaskExecutor{
		spec: &task.CreateCdcDetails{
			TaskId:   "task-1",
			TaskName: "task-name",
			Accounts: []*task.Account{
				{Id: 0},
			},
		},
		tables: cdc.PatternTuples{
			Pts: []*cdc.PatternTuple{
				{
					Source: cdc.PatternTable{
						Database: "db1",
						Table:    cdc.CDCPitrGranularity_All,
					},
				},
			},
		},
		ie:             executor,
		cnEngine:       eng,
		runningReaders: &sync.Map{},
		stateMachine:   NewExecutorStateMachine(),
		activeRoutine:  cdc.NewCdcActiveRoutine(),
		holdCh:         make(chan int, 1),
	}
	require.NoError(t, cdcTask.stateMachine.Transition(TransitionStart))
	require.NoError(t, cdcTask.stateMachine.Transition(TransitionStartSuccess))

	mp := map[uint32]cdc.TblMap{
		0: {
			"db1.tb1": &cdc.DbTableInfo{HasUserPrimaryKey: true,
				SourceDbName:  "db1",
				SourceTblName: "tb1",
			},
		},
	}
	err := cdcTask.handleNewTables(mp)
	require.Error(t, err)
	require.Equal(t, StateFailed, cdcTask.stateMachine.State())
	require.Len(t, executor.execSQLs, 1)
	require.Contains(t, executor.execSQLs[0], "SET state = 'failed'")
	require.Contains(t, executor.execSQLs[0], "task-1")
}

func TestCdcTask_RestartRunningTaskUnregistersOldDetector(t *testing.T) {
	detector := createMockTableDetector()
	require.True(t, detector.RegisterIfAbsent("task-1", 0, []string{"db1"}, []string{"tb1"}, func(map[uint32]cdc.TblMap) error {
		return nil
	}))
	require.True(t, detector.IsTaskRegistered("task-1"))

	started := make(chan struct{}, 1)
	cdcTask := &CDCTaskExecutor{
		tableDetector: detector,
		spec: &task.CreateCdcDetails{
			TaskId:   "task-1",
			TaskName: "task-name",
		},
		stateMachine:  NewExecutorStateMachine(),
		activeRoutine: cdc.NewCdcActiveRoutine(),
		holdCh:        make(chan int, 1),
		startFunc: func(context.Context) error {
			started <- struct{}{}
			return nil
		},
	}
	require.NoError(t, cdcTask.stateMachine.Transition(TransitionStart))
	require.NoError(t, cdcTask.stateMachine.Transition(TransitionStartSuccess))

	require.NoError(t, cdcTask.Restart())
	<-started

	require.False(t, detector.IsTaskRegistered("task-1"))
}

func TestCdcTask_PermanentTableErrorDoesNotFailWhilePausing(t *testing.T) {
	executor := &captureCDCExecutor{}
	cdcTask := &CDCTaskExecutor{
		spec: &task.CreateCdcDetails{
			TaskId:   "task-1",
			TaskName: "task-name",
			Accounts: []*task.Account{
				{Id: 0},
			},
		},
		ie:             executor,
		stateMachine:   NewExecutorStateMachine(),
		activeRoutine:  cdc.NewCdcActiveRoutine(),
		holdCh:         make(chan int, 1),
		runningReaders: &sync.Map{},
	}
	require.NoError(t, cdcTask.stateMachine.Transition(TransitionStart))
	require.NoError(t, cdcTask.stateMachine.Transition(TransitionStartSuccess))
	require.NoError(t, cdcTask.stateMachine.Transition(TransitionPause))

	err := cdcTask.failTaskForPermanentTableError(context.Background(), &cdc.DbTableInfo{HasUserPrimaryKey: true,
		SourceDbName:  "db1",
		SourceTblName: "tb1",
	})
	require.Error(t, err)
	require.Equal(t, StatePausing, cdcTask.stateMachine.State())
	require.Empty(t, executor.capturedExecSQLs())
	select {
	case <-cdcTask.holdCh:
		t.Fatal("permanent error should not release Start while pause owns the state transition")
	default:
	}
}

func TestCdcTask_StaleCallbackDoesNotFailRestartGeneration(t *testing.T) {
	stubGetTxnOp := gostub.Stub(&cdc.GetTxnOp, func(context.Context, engine.Engine, client.TxnClient, string) (client.TxnOperator, error) {
		return nil, nil
	})
	defer stubGetTxnOp.Reset()

	stubFinishTxnOp := gostub.Stub(&cdc.FinishTxnOp, func(context.Context, error, client.TxnOperator, engine.Engine) {})
	defer stubFinishTxnOp.Reset()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()

	executor := &captureCDCExecutor{}
	cdcTask := &CDCTaskExecutor{
		spec: &task.CreateCdcDetails{
			TaskId:   "task-1",
			TaskName: "task-name",
			Accounts: []*task.Account{
				{Id: 0},
			},
		},
		tables: cdc.PatternTuples{
			Pts: []*cdc.PatternTuple{
				{
					Source: cdc.PatternTable{
						Database: "db1",
						Table:    cdc.CDCPitrGranularity_All,
					},
				},
			},
		},
		ie:             executor,
		cnEngine:       eng,
		runningReaders: &sync.Map{},
		stateMachine:   NewExecutorStateMachine(),
		activeRoutine:  cdc.NewCdcActiveRoutine(),
		holdCh:         make(chan int, 1),
	}
	require.NoError(t, cdcTask.stateMachine.Transition(TransitionStart))
	require.NoError(t, cdcTask.stateMachine.Transition(TransitionStartSuccess))

	staleGeneration := cdcTask.callbackGeneration.Load()
	stubGetTableErrMsg := gostub.Stub(&GetTableErrMsg, func(context.Context, uint32, ie.InternalExecutor, string, *cdc.DbTableInfo) (bool, error) {
		cdcTask.callbackGeneration.Add(1)
		return true, nil
	})
	defer stubGetTableErrMsg.Reset()

	err := cdcTask.handleNewTablesForGeneration(staleGeneration, map[uint32]cdc.TblMap{
		0: {
			"db1.tb1": &cdc.DbTableInfo{HasUserPrimaryKey: true,
				SourceDbName:  "db1",
				SourceTblName: "tb1",
			},
		},
	})
	require.NoError(t, err)
	require.Equal(t, StateRunning, cdcTask.stateMachine.State())
	require.Empty(t, executor.capturedExecSQLs())
}

func TestCdcTask_RestartDrainsInflightHandleNewTablesCallback(t *testing.T) {
	stubGetTxnOp := gostub.Stub(&cdc.GetTxnOp, func(context.Context, engine.Engine, client.TxnClient, string) (client.TxnOperator, error) {
		return nil, nil
	})
	defer stubGetTxnOp.Reset()

	stubFinishTxnOp := gostub.Stub(&cdc.FinishTxnOp, func(context.Context, error, client.TxnOperator, engine.Engine) {})
	defer stubFinishTxnOp.Reset()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()

	callbackEntered := make(chan struct{}, 1)
	releaseCallback := make(chan struct{})
	stubGetTableErrMsg := gostub.Stub(&GetTableErrMsg, func(context.Context, uint32, ie.InternalExecutor, string, *cdc.DbTableInfo) (bool, error) {
		callbackEntered <- struct{}{}
		<-releaseCallback
		return false, moerr.NewInternalErrorNoCtx("stale callback stopped")
	})
	defer stubGetTableErrMsg.Reset()

	started := make(chan struct{}, 1)
	cdcTask := &CDCTaskExecutor{
		spec: &task.CreateCdcDetails{
			TaskId:   "task-1",
			TaskName: "task-name",
			Accounts: []*task.Account{
				{Id: 0},
			},
		},
		tables: cdc.PatternTuples{
			Pts: []*cdc.PatternTuple{
				{
					Source: cdc.PatternTable{
						Database: "db1",
						Table:    cdc.CDCPitrGranularity_All,
					},
				},
			},
		},
		cnEngine:       eng,
		runningReaders: &sync.Map{},
		stateMachine:   NewExecutorStateMachine(),
		activeRoutine:  cdc.NewCdcActiveRoutine(),
		holdCh:         make(chan int, 1),
		startFunc: func(context.Context) error {
			started <- struct{}{}
			return nil
		},
	}
	require.NoError(t, cdcTask.stateMachine.Transition(TransitionStart))
	require.NoError(t, cdcTask.stateMachine.Transition(TransitionStartSuccess))

	callbackDone := make(chan error, 1)
	go func() {
		callbackDone <- cdcTask.handleNewTablesForGeneration(cdcTask.callbackGeneration.Load(), map[uint32]cdc.TblMap{
			0: {
				"db1.tb1": &cdc.DbTableInfo{HasUserPrimaryKey: true,
					SourceDbName:  "db1",
					SourceTblName: "tb1",
				},
			},
		})
	}()
	<-callbackEntered

	restartDone := make(chan error, 1)
	go func() {
		restartDone <- cdcTask.Restart()
	}()

	select {
	case <-started:
		t.Fatal("restart should wait for in-flight handleNewTables callback before starting a new generation")
	case <-time.After(50 * time.Millisecond):
	}

	close(releaseCallback)
	require.Error(t, <-callbackDone)
	require.NoError(t, <-restartDone)
	<-started
}

func TestCdcTask_RestartFromPausedClearsPermanentTableErrors(t *testing.T) {
	executor := &captureCDCExecutor{}
	started := make(chan struct{}, 1)
	cdcTask := &CDCTaskExecutor{
		spec: &task.CreateCdcDetails{
			TaskId:   "task-1",
			TaskName: "task-name",
			Accounts: []*task.Account{
				{Id: 0},
			},
		},
		ie:             executor,
		stateMachine:   NewExecutorStateMachine(),
		activeRoutine:  cdc.NewCdcActiveRoutine(),
		holdCh:         make(chan int, 1),
		runningReaders: &sync.Map{},
		startFunc: func(context.Context) error {
			started <- struct{}{}
			return nil
		},
	}
	require.NoError(t, cdcTask.stateMachine.Transition(TransitionStart))
	require.NoError(t, cdcTask.stateMachine.Transition(TransitionStartSuccess))
	require.NoError(t, cdcTask.stateMachine.Transition(TransitionPause))
	require.NoError(t, cdcTask.stateMachine.Transition(TransitionPauseComplete))

	require.NoError(t, cdcTask.Restart())
	<-started

	require.True(t, executor.tableErrorsAreCleared())
	sqls := executor.capturedExecSQLs()
	require.Len(t, sqls, 1)
	require.Contains(t, sqls[0], "UPDATE `mo_catalog`.`mo_cdc_watermark` SET err_msg = ''")
	require.Contains(t, sqls[0], "task-1")
}

func TestCdcTask_RestartFromFailedUpdatesFailedMetrics(t *testing.T) {
	failedGauge := v2.CdcTaskTotalGauge.WithLabelValues("failed")
	failedBefore := readFrontendGaugeValue(t, failedGauge)

	executor := &captureCDCExecutor{}
	started := make(chan struct{}, 1)
	cdcTask := &CDCTaskExecutor{
		spec: &task.CreateCdcDetails{
			TaskId:   "task-1",
			TaskName: "task-name",
			Accounts: []*task.Account{
				{Id: 0},
			},
		},
		ie:             executor,
		stateMachine:   NewExecutorStateMachine(),
		activeRoutine:  cdc.NewCdcActiveRoutine(),
		holdCh:         make(chan int, 1),
		runningReaders: &sync.Map{},
		startFunc: func(context.Context) error {
			started <- struct{}{}
			return nil
		},
	}
	require.NoError(t, cdcTask.stateMachine.Transition(TransitionStart))
	require.NoError(t, cdcTask.stateMachine.Transition(TransitionStartSuccess))

	err := cdcTask.failTaskForPermanentTableError(context.Background(), &cdc.DbTableInfo{HasUserPrimaryKey: true,
		SourceDbName:  "db1",
		SourceTblName: "tb1",
	})
	require.Error(t, err)
	require.Equal(t, failedBefore+1, readFrontendGaugeValue(t, failedGauge))

	require.NoError(t, cdcTask.Restart())
	<-started
	require.Equal(t, failedBefore, readFrontendGaugeValue(t, failedGauge))
}

func TestCdcTask_handleNewTables_GetTxnOpErr(t *testing.T) {
	stub1 := gostub.Stub(&cdc.GetTxnOp, func(context.Context, engine.Engine, client.TxnClient, string) (client.TxnOperator, error) {
		return nil, moerr.NewInternalErrorNoCtx("ERR")
	})
	defer stub1.Reset()

	stub2 := gostub.Stub(&cdc.FinishTxnOp, func(context.Context, error, client.TxnOperator, engine.Engine) {})
	defer stub2.Reset()

	// Setup CDC test stubs for TableChangeStream (though this test should fail before creating reader)
	cdcStubs := setupCDCTestStubs(t)
	defer func() {
		for _, s := range cdcStubs {
			s.Reset()
		}
	}()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()

	cdcTask := &CDCTaskExecutor{
		spec: &task.CreateCdcDetails{
			Accounts: []*task.Account{{Id: 0}},
		},
		tables: cdc.PatternTuples{
			Pts: []*cdc.PatternTuple{
				{
					Source: cdc.PatternTable{
						Database: "db1",
						Table:    cdc.CDCPitrGranularity_All,
					},
				},
			},
		},
		exclude:        regexp.MustCompile("db1.tb1"),
		cnEngine:       eng,
		runningReaders: &sync.Map{},
	}

	mp := map[uint32]cdc.TblMap{
		0: {
			"db1.tb1": &cdc.DbTableInfo{HasUserPrimaryKey: true},
			"db2.tb1": &cdc.DbTableInfo{HasUserPrimaryKey: true},
		},
	}
	err := cdcTask.handleNewTables(mp)
	require.Error(t, err)
}

func TestCdcTask_handleNewTables_NewEngineFailed(t *testing.T) {
	stub1 := gostub.Stub(&cdc.GetTxnOp, func(context.Context, engine.Engine, client.TxnClient, string) (client.TxnOperator, error) {
		return nil, nil
	})
	defer stub1.Reset()

	stub2 := gostub.Stub(&cdc.FinishTxnOp, func(context.Context, error, client.TxnOperator, engine.Engine) {})
	defer stub2.Reset()

	// Setup CDC test stubs for TableChangeStream
	cdcStubs := setupCDCTestStubs(t)
	defer func() {
		for _, s := range cdcStubs {
			s.Reset()
		}
	}()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()

	cdcTask := &CDCTaskExecutor{
		spec: &task.CreateCdcDetails{
			Accounts: []*task.Account{{Id: 0}},
		},
		tables: cdc.PatternTuples{
			Pts: []*cdc.PatternTuple{
				{
					Source: cdc.PatternTable{
						Database: "db1",
						Table:    cdc.CDCPitrGranularity_All,
					},
				},
			},
		},
		exclude:        regexp.MustCompile("db1.tb1"),
		cnEngine:       eng,
		runningReaders: &sync.Map{},
	}

	mp := map[uint32]cdc.TblMap{
		0: {
			"db1.tb1": &cdc.DbTableInfo{HasUserPrimaryKey: true},
			"db2.tb1": &cdc.DbTableInfo{HasUserPrimaryKey: true},
		},
	}
	fault.Enable()
	objectio.SimpleInject(objectio.FJ_CDCHandleErr)
	err := cdcTask.handleNewTables(mp)
	require.Error(t, err)
	fault.Disable()
}

func TestCdcTask_handleNewTables_existingReaderWithDifferentTableID(t *testing.T) {
	stub1 := gostub.Stub(&cdc.GetTxnOp, func(context.Context, engine.Engine, client.TxnClient, string) (client.TxnOperator, error) {
		return nil, nil
	})
	defer stub1.Reset()

	stub2 := gostub.Stub(&cdc.FinishTxnOp, func(context.Context, error, client.TxnOperator, engine.Engine) {})
	defer stub2.Reset()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()

	wg := &sync.WaitGroup{}
	wg.Add(1)
	oldReader := &mockChangeReader{
		info: &cdc.DbTableInfo{HasUserPrimaryKey: true, SourceTblId: 100},
		wg:   wg,
	}

	cdcTask := &CDCTaskExecutor{
		spec: &task.CreateCdcDetails{Accounts: []*task.Account{{Id: 0}}},
		tables: cdc.PatternTuples{
			Pts: []*cdc.PatternTuple{
				{
					Source: cdc.PatternTable{
						Database: "db1",
						Table:    cdc.CDCPitrGranularity_All,
					},
				},
			},
		},
		exclude:        regexp.MustCompile("db1.important_table"),
		cnEngine:       eng,
		runningReaders: &sync.Map{},
	}
	cdcTask.runningReaders.Store("db1.important_table", oldReader)

	go func() {
		time.Sleep(1000 * time.Millisecond)
		wg.Done()
	}()

	newTable := &cdc.DbTableInfo{HasUserPrimaryKey: true, SourceTblId: 200}
	mp := map[uint32]cdc.TblMap{
		0: {"db1.important_table": newTable},
	}

	cdcTask.handleNewTables(mp)
}

func TestCdcTask_handleNewTablesStopsReaderRemovedFromScan(t *testing.T) {
	stub1 := gostub.Stub(&cdc.GetTxnOp, func(context.Context, engine.Engine, client.TxnClient, string) (client.TxnOperator, error) {
		return nil, nil
	})
	defer stub1.Reset()

	stub2 := gostub.Stub(&cdc.FinishTxnOp, func(context.Context, error, client.TxnOperator, engine.Engine) {})
	defer stub2.Reset()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()

	closeCh := make(chan struct{})
	readerInfo := &cdc.DbTableInfo{HasUserPrimaryKey: true,
		SourceDbName:  "db1",
		SourceTblName: "child",
		SourceTblId:   1001,
		SinkDbName:    "live_sink_db",
		SinkTblName:   "live_sink_table",
	}
	oldReader := &mockChangeReader{
		info:    readerInfo,
		closeCh: closeCh,
	}

	cdcTask := &CDCTaskExecutor{
		spec: &task.CreateCdcDetails{
			TaskId:   "task-removed-from-scan",
			TaskName: "task-removed-from-scan",
			Accounts: []*task.Account{
				{Id: 0},
			},
		},
		tables: cdc.PatternTuples{
			Pts: []*cdc.PatternTuple{
				{
					Source: cdc.PatternTable{
						Database: "db1",
						Table:    cdc.CDCPitrGranularity_All,
					},
					Sink: cdc.PatternTable{
						Database: cdc.CDCPitrGranularity_All,
						Table:    cdc.CDCPitrGranularity_All,
					},
				},
			},
		},
		cnEngine:       eng,
		runningReaders: &sync.Map{},
	}
	cdcTask.runningReaders.Store("db1.child", oldReader)

	err := cdcTask.handleNewTables(map[uint32]cdc.TblMap{0: {}})
	require.NoError(t, err)

	select {
	case <-closeCh:
	case <-time.After(time.Second):
		t.Fatal("expected removed reader to be closed")
	}
	require.Eventually(t, func() bool {
		_, ok := cdcTask.runningReaders.Load("db1.child")
		return !ok
	}, time.Second, time.Millisecond)
	require.Equal(t, "live_sink_db", readerInfo.SinkDbName)
	require.Equal(t, "live_sink_table", readerInfo.SinkTblName)
}

func TestCdcTask_handleNewTablesFailsWhenRunningTableLosesPrimaryKey(t *testing.T) {
	stubGetTxnOp := gostub.Stub(&cdc.GetTxnOp, func(context.Context, engine.Engine, client.TxnClient, string) (client.TxnOperator, error) {
		return nil, nil
	})
	defer stubGetTxnOp.Reset()
	stubFinishTxnOp := gostub.Stub(&cdc.FinishTxnOp, func(context.Context, error, client.TxnOperator, engine.Engine) {})
	defer stubFinishTxnOp.Reset()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil)

	closeCh := make(chan struct{})
	reader := &mockChangeReader{
		info:    &cdc.DbTableInfo{HasUserPrimaryKey: true, SourceDbName: "db1", SourceTblName: "orders", SourceTblId: 1001},
		closeCh: closeCh,
	}
	executor := &captureCDCExecutor{}
	cdcTask := &CDCTaskExecutor{
		spec: &task.CreateCdcDetails{
			TaskId: "task-pk-dropped", TaskName: "task-pk-dropped",
			Accounts: []*task.Account{{Id: 0}},
		},
		tables: cdc.PatternTuples{Pts: []*cdc.PatternTuple{{
			Source: cdc.PatternTable{Database: "db1", Table: cdc.CDCPitrGranularity_All},
			Sink:   cdc.PatternTable{Database: cdc.CDCPitrGranularity_All, Table: cdc.CDCPitrGranularity_All},
		}}},
		cnEngine: eng, ie: executor, stateMachine: NewExecutorStateMachine(),
		activeRoutine: cdc.NewCdcActiveRoutine(), holdCh: make(chan int, 1),
		runningReaders: &sync.Map{},
	}
	require.NoError(t, cdcTask.stateMachine.Transition(TransitionStart))
	require.NoError(t, cdcTask.stateMachine.Transition(TransitionStartSuccess))
	cdcTask.runningReaders.Store("db1.orders", reader)

	err := cdcTask.handleNewTables(map[uint32]cdc.TblMap{0: {
		"db1.orders": {
			SourceDbName: "db1", SourceTblName: "orders", SourceTblId: 1001,
			HasUserPrimaryKey: false,
		},
	}})
	require.Error(t, err)
	require.Equal(t, StateFailed, cdcTask.stateMachine.State())
	select {
	case <-closeCh:
	case <-time.After(time.Second):
		t.Fatal("expected reader to be closed after primary-key loss")
	}
}

func TestCdcTask_handleNewTablesKeepsBlockedRemovedReaderOwnership(t *testing.T) {
	stub1 := gostub.Stub(&cdc.GetTxnOp, func(context.Context, engine.Engine, client.TxnClient, string) (client.TxnOperator, error) {
		return nil, nil
	})
	defer stub1.Reset()

	stub2 := gostub.Stub(&cdc.FinishTxnOp, func(context.Context, error, client.TxnOperator, engine.Engine) {})
	defer stub2.Reset()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()

	closeCh := make(chan struct{})
	waitCh := make(chan struct{})
	var closeCalls atomic.Int32
	var waitCalls atomic.Int32
	oldReader := &mockChangeReader{
		info:       &cdc.DbTableInfo{HasUserPrimaryKey: true, SourceDbName: "db1", SourceTblName: "child", SourceTblId: 1001},
		closeCh:    closeCh,
		waitCh:     waitCh,
		closeCalls: &closeCalls,
		waitCalls:  &waitCalls,
	}
	t.Cleanup(func() {
		close(waitCh)
	})

	cdcTask := &CDCTaskExecutor{
		spec: &task.CreateCdcDetails{
			TaskId:   "task-removed-from-scan-timeout",
			TaskName: "task-removed-from-scan-timeout",
			Accounts: []*task.Account{
				{Id: 0},
			},
		},
		tables: cdc.PatternTuples{
			Pts: []*cdc.PatternTuple{
				{
					Source: cdc.PatternTable{
						Database: "db1",
						Table:    cdc.CDCPitrGranularity_All,
					},
					Sink: cdc.PatternTable{
						Database: cdc.CDCPitrGranularity_All,
						Table:    cdc.CDCPitrGranularity_All,
					},
				},
			},
		},
		cnEngine:       eng,
		runningReaders: &sync.Map{},
	}
	cdcTask.runningReaders.Store("db1.child", oldReader)

	err := cdcTask.handleNewTables(map[uint32]cdc.TblMap{0: {}})
	require.NoError(t, err)

	select {
	case <-closeCh:
	case <-time.After(time.Second):
		t.Fatal("expected removed reader to be closed")
	}
	val, ok := cdcTask.runningReaders.Load("db1.child")
	require.True(t, ok)
	require.Same(t, oldReader, val)
	require.Equal(t, int32(1), closeCalls.Load())
	require.Eventually(t, func() bool {
		return waitCalls.Load() == 1
	}, time.Second, time.Millisecond)

	start := time.Now()
	err = cdcTask.handleNewTables(map[uint32]cdc.TblMap{0: {}})
	require.NoError(t, err)
	require.Less(t, time.Since(start), 200*time.Millisecond)
	require.Equal(t, int32(1), closeCalls.Load())
	require.Equal(t, int32(1), waitCalls.Load())
	val, ok = cdcTask.runningReaders.Load("db1.child")
	require.True(t, ok)
	require.Same(t, oldReader, val)

	start = time.Now()
	err = cdcTask.handleNewTables(map[uint32]cdc.TblMap{
		0: {
			"db1.child": &cdc.DbTableInfo{HasUserPrimaryKey: true, SourceDbName: "db1", SourceTblName: "child", SourceTblId: 2002},
		},
	})
	require.NoError(t, err)
	require.Less(t, time.Since(start), 200*time.Millisecond)
	require.Equal(t, int32(1), closeCalls.Load())
	require.Equal(t, int32(1), waitCalls.Load())
	val, ok = cdcTask.runningReaders.Load("db1.child")
	require.True(t, ok)
	require.Same(t, oldReader, val)

	err = cdcTask.handleNewTables(map[uint32]cdc.TblMap{
		0: {
			"db1.child": &cdc.DbTableInfo{HasUserPrimaryKey: true, SourceDbName: "db1", SourceTblName: "child", SourceTblId: 1001},
		},
	})
	require.NoError(t, err)
	val, ok = cdcTask.runningReaders.Load("db1.child")
	require.True(t, ok)
	require.Same(t, oldReader, val)
}

func TestCdcTask_handleNewTablesDoesNotWaitForBlockedRemovedReaderClose(t *testing.T) {
	stub1 := gostub.Stub(&cdc.GetTxnOp, func(context.Context, engine.Engine, client.TxnClient, string) (client.TxnOperator, error) {
		return nil, nil
	})
	defer stub1.Reset()

	stub2 := gostub.Stub(&cdc.FinishTxnOp, func(context.Context, error, client.TxnOperator, engine.Engine) {})
	defer stub2.Reset()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()

	closeCh := make(chan struct{})
	closeBlockCh := make(chan struct{})
	var closeCalls atomic.Int32
	var waitCalls atomic.Int32
	oldReader := &mockChangeReader{
		info:         &cdc.DbTableInfo{HasUserPrimaryKey: true, SourceDbName: "db1", SourceTblName: "child", SourceTblId: 1001},
		closeCh:      closeCh,
		closeBlockCh: closeBlockCh,
		closeCalls:   &closeCalls,
		waitCalls:    &waitCalls,
	}
	t.Cleanup(func() {
		close(closeBlockCh)
	})

	cdcTask := &CDCTaskExecutor{
		spec: &task.CreateCdcDetails{
			TaskId:   "task-removed-from-scan-close-timeout",
			TaskName: "task-removed-from-scan-close-timeout",
			Accounts: []*task.Account{
				{Id: 0},
			},
		},
		tables: cdc.PatternTuples{
			Pts: []*cdc.PatternTuple{
				{
					Source: cdc.PatternTable{
						Database: "db1",
						Table:    cdc.CDCPitrGranularity_All,
					},
					Sink: cdc.PatternTable{
						Database: cdc.CDCPitrGranularity_All,
						Table:    cdc.CDCPitrGranularity_All,
					},
				},
			},
		},
		cnEngine:       eng,
		runningReaders: &sync.Map{},
	}
	cdcTask.runningReaders.Store("db1.child", oldReader)

	start := time.Now()
	err := cdcTask.handleNewTables(map[uint32]cdc.TblMap{0: {}})
	require.NoError(t, err)
	require.Less(t, time.Since(start), 200*time.Millisecond)

	select {
	case <-closeCh:
	case <-time.After(time.Second):
		t.Fatal("expected removed reader close to start")
	}
	require.Equal(t, int32(1), closeCalls.Load())
	require.Equal(t, int32(0), waitCalls.Load())
	val, ok := cdcTask.runningReaders.Load("db1.child")
	require.True(t, ok)
	require.Same(t, oldReader, val)
}

func TestCdcTask_handleNewTablesStartsRemovedReaderShutdownsWithoutWaiting(t *testing.T) {
	stub1 := gostub.Stub(&cdc.GetTxnOp, func(context.Context, engine.Engine, client.TxnClient, string) (client.TxnOperator, error) {
		return nil, nil
	})
	defer stub1.Reset()

	stub2 := gostub.Stub(&cdc.FinishTxnOp, func(context.Context, error, client.TxnOperator, engine.Engine) {})
	defer stub2.Reset()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()

	closeBlockCh := make(chan struct{})
	var closeCalls atomic.Int32
	var waitCalls atomic.Int32
	t.Cleanup(func() {
		close(closeBlockCh)
	})

	cdcTask := &CDCTaskExecutor{
		spec: &task.CreateCdcDetails{
			TaskId:   "task-removed-from-scan-batch-timeout",
			TaskName: "task-removed-from-scan-batch-timeout",
			Accounts: []*task.Account{
				{Id: 0},
			},
		},
		tables: cdc.PatternTuples{
			Pts: []*cdc.PatternTuple{
				{
					Source: cdc.PatternTable{
						Database: "db1",
						Table:    cdc.CDCPitrGranularity_All,
					},
					Sink: cdc.PatternTable{
						Database: cdc.CDCPitrGranularity_All,
						Table:    cdc.CDCPitrGranularity_All,
					},
				},
			},
		},
		cnEngine:       eng,
		runningReaders: &sync.Map{},
	}

	const readerCount = 3
	for i := 0; i < readerCount; i++ {
		tableName := fmt.Sprintf("child_%d", i)
		reader := &mockChangeReader{
			info: &cdc.DbTableInfo{HasUserPrimaryKey: true,
				SourceDbName:  "db1",
				SourceTblName: tableName,
				SourceTblId:   uint64(1000 + i),
			},
			closeBlockCh: closeBlockCh,
			closeCalls:   &closeCalls,
			waitCalls:    &waitCalls,
		}
		cdcTask.runningReaders.Store("db1."+tableName, reader)
	}

	start := time.Now()
	err := cdcTask.handleNewTables(map[uint32]cdc.TblMap{0: {}})
	elapsed := time.Since(start)
	require.NoError(t, err)
	require.Less(t, elapsed, 200*time.Millisecond)
	require.Eventually(t, func() bool {
		return closeCalls.Load() == readerCount
	}, time.Second, time.Millisecond)
	require.Equal(t, int32(0), waitCalls.Load())

	for i := 0; i < readerCount; i++ {
		val, ok := cdcTask.runningReaders.Load(fmt.Sprintf("db1.child_%d", i))
		require.True(t, ok)
		require.NotNil(t, val)
	}
}

func TestCdcTask_handleNewTablesDoesNotWaitAcrossTaskCallbacks(t *testing.T) {
	stub1 := gostub.Stub(&cdc.GetTxnOp, func(context.Context, engine.Engine, client.TxnClient, string) (client.TxnOperator, error) {
		return nil, nil
	})
	defer stub1.Reset()

	stub2 := gostub.Stub(&cdc.FinishTxnOp, func(context.Context, error, client.TxnOperator, engine.Engine) {})
	defer stub2.Reset()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()

	closeBlockCh := make(chan struct{})
	var closeCalls atomic.Int32
	t.Cleanup(func() {
		close(closeBlockCh)
	})

	const taskCount = 3
	tasks := make([]*CDCTaskExecutor, 0, taskCount)
	for i := 0; i < taskCount; i++ {
		cdcTask := &CDCTaskExecutor{
			spec: &task.CreateCdcDetails{
				TaskId:   fmt.Sprintf("task-removed-from-scan-callback-%d", i),
				TaskName: fmt.Sprintf("task-removed-from-scan-callback-%d", i),
				Accounts: []*task.Account{
					{Id: 0},
				},
			},
			tables: cdc.PatternTuples{
				Pts: []*cdc.PatternTuple{
					{
						Source: cdc.PatternTable{
							Database: "db1",
							Table:    cdc.CDCPitrGranularity_All,
						},
						Sink: cdc.PatternTable{
							Database: cdc.CDCPitrGranularity_All,
							Table:    cdc.CDCPitrGranularity_All,
						},
					},
				},
			},
			cnEngine:       eng,
			runningReaders: &sync.Map{},
		}
		reader := &mockChangeReader{
			info: &cdc.DbTableInfo{HasUserPrimaryKey: true,
				SourceDbName:  "db1",
				SourceTblName: fmt.Sprintf("child_%d", i),
				SourceTblId:   uint64(1000 + i),
			},
			closeBlockCh: closeBlockCh,
			closeCalls:   &closeCalls,
		}
		cdcTask.runningReaders.Store(fmt.Sprintf("db1.child_%d", i), reader)
		tasks = append(tasks, cdcTask)
	}

	start := time.Now()
	for _, cdcTask := range tasks {
		err := cdcTask.handleNewTables(map[uint32]cdc.TblMap{0: {}})
		require.NoError(t, err)
	}
	require.Less(t, time.Since(start), 200*time.Millisecond)
	require.Eventually(t, func() bool {
		return closeCalls.Load() == taskCount
	}, time.Second, time.Millisecond)
}

// setupCDCTestStubs sets up all necessary stubs for CDC tests that create TableChangeStream
// This prevents nil pointer panics when TableChangeStream.Run() is called in goroutines
func setupCDCTestStubs(t *testing.T) []*gostub.Stubs {
	var stubs []*gostub.Stubs

	// Stub GetTableDef to return a valid tableDef
	stubs = append(stubs, gostub.Stub(&cdc.GetTableDef, func(context.Context, client.TxnOperator, engine.Engine, uint64) (*plan.TableDef, error) {
		return &plan.TableDef{
			Cols: []*plan.ColDef{
				{Name: "id"},
				{Name: "ts"},
			},
			Pkey: &plan.PrimaryKeyDef{
				Names: []string{"id"},
			},
			Name2ColIndex: map[string]int32{
				"id": 0,
				"ts": 1,
			},
		}, nil
	}))

	// Stub GetTxn
	stubs = append(stubs, gostub.Stub(&cdc.GetTxn, func(ctx context.Context, cnEngine engine.Engine, txnOp client.TxnOperator) error {
		return nil
	}))

	// Stub GetRelationById to prevent nil pointer in processOneRound
	stubs = append(stubs, gostub.Stub(&cdc.GetRelationById, func(ctx context.Context, cnEngine engine.Engine, txnOp client.TxnOperator, tableId uint64) (dbName string, tblName string, rel engine.Relation, err error) {
		// Return error to stop the reader loop quickly
		return "", "", nil, moerr.NewInternalError(ctx, "test stub - no relation")
	}))

	// Stub TryEnterRunSql to avoid touching real txn state in tests.
	stubs = append(stubs, gostub.Stub(&cdc.TryEnterRunSql, func(context.Context, client.TxnOperator, string) (func(), error) {
		return func() {}, nil
	}))

	return stubs
}

type mockChangeReader struct {
	info         *cdc.DbTableInfo
	wg           *sync.WaitGroup
	closeCh      chan struct{}
	closeOnce    sync.Once
	closeBlockCh chan struct{}
	waitCh       chan struct{}
	closeCalls   *atomic.Int32
	waitCalls    *atomic.Int32
}

func (m *mockChangeReader) Run(ctx context.Context, ar *cdc.ActiveRoutine) {}

func (m *mockChangeReader) Close() {
	if m.closeCalls != nil {
		m.closeCalls.Add(1)
	}
	if m.closeCh != nil {
		m.closeOnce.Do(func() {
			close(m.closeCh)
		})
	}
	if m.closeBlockCh != nil {
		<-m.closeBlockCh
	}
}

func (m *mockChangeReader) Wait() {
	if m.waitCalls != nil {
		m.waitCalls.Add(1)
	}
	if m.waitCh != nil {
		<-m.waitCh
		return
	}
	if m.wg != nil {
		m.wg.Wait()
	}
}

func (m *mockChangeReader) GetTableInfo() *cdc.DbTableInfo {
	return m.info
}

func TestCdcTask_checkPitr(t *testing.T) {
	pts := &cdc.PatternTuples{
		Pts: []*cdc.PatternTuple{
			{
				Source: cdc.PatternTable{
					Database: "db1",
					Table:    "tb1",
				},
			},
			{
				Source: cdc.PatternTable{
					Database: "db2",
					Table:    cdc.CDCPitrGranularity_All,
				},
			},
			{
				Source: cdc.PatternTable{
					Database: cdc.CDCPitrGranularity_All,
					Table:    cdc.CDCPitrGranularity_All,
				},
			},
		},
	}

	stubGetPitrLength := gostub.Stub(&getPitrLengthAndUnit,
		func(_ context.Context, _ BackgroundExec, level, _, _, _ string) (int64, string, bool, error) {
			return 0, "", level == "table", nil
		},
	)
	err := CDCCheckPitrGranularity(context.Background(), nil, "acc1", pts, 0)
	assert.Error(t, err)
	stubGetPitrLength.Reset()

	stubGetPitrLength = gostub.Stub(&getPitrLengthAndUnit,
		func(_ context.Context, _ BackgroundExec, _, _, _, _ string) (int64, string, bool, error) {
			return 0, "", false, moerr.NewInternalErrorNoCtx("")
		},
	)
	err = CDCCheckPitrGranularity(context.Background(), nil, "acc1", pts, 0, 1)
	assert.Error(t, err)
	stubGetPitrLength.Reset()

	stubGetPitrLength = gostub.Stub(&getPitrLengthAndUnit,
		func(_ context.Context, _ BackgroundExec, _, _, _, _ string) (int64, string, bool, error) {
			return 0, "", true, nil
		},
	)
	err = CDCCheckPitrGranularity(context.Background(), nil, "acc1", pts)
	assert.NoError(t, err)
	stubGetPitrLength.Reset()
}

func Test_parseTimestamp(t *testing.T) {
	_, err := CDCStrToTime("2006-01-02 15:04:05", time.Local)
	assert.NoError(t, err)

	_, err = CDCStrToTime("2006-01-02T15:04:05-07:00", nil)
	assert.NoError(t, err)
}

func TestCDCStrToTSRoundTripPreservesLogicalTime(t *testing.T) {
	want := types.BuildTS(1710000000000000000, 3)
	got, err := CDCStrToTS(want.ToString())
	require.NoError(t, err)
	require.Equal(t, want, got)

	// Existing wall-clock task rows and explicit user timestamps retain the
	// historical logical-zero interpretation.
	legacy, err := CDCStrToTS("2026-09-09T01:02:03.456789Z")
	require.NoError(t, err)
	require.Equal(t, int64(0), int64(legacy.Logical()))
}

// TestCDCStrToTSPersistedBoundaryZoneIndependent proves that the persisted
// StartTs/EndTs boundary (RFC3339 with the offset applied at creation) is
// re-parsed into the identical physical timestamp no matter which session
// later loads the task row: CDCStrToTS takes no time zone.
func TestCDCStrToTSPersistedBoundaryZoneIndependent(t *testing.T) {
	fromUTC, err := CDCStrToTS("2025-01-02T03:04:05Z")
	require.NoError(t, err)
	fromCST, err := CDCStrToTS("2025-01-02T11:04:05+08:00")
	require.NoError(t, err)
	require.Equal(t, fromUTC, fromCST)
}

func TestCDCParseGranularityTuple(t *testing.T) {
	tests := []struct {
		name    string
		level   string
		pattern string
		dup     map[string]struct{}
		want    *cdc.PatternTuple
		wantErr bool
	}{
		{
			name:    "db level - single db",
			level:   cdc.CDCPitrGranularity_DB,
			pattern: "db1",
			dup:     make(map[string]struct{}),
			want: &cdc.PatternTuple{
				OriginString: "db1",
				Source: cdc.PatternTable{
					Database: "db1",
					Table:    cdc.CDCPitrGranularity_All,
				},
				Sink: cdc.PatternTable{
					Database: "db1",
					Table:    cdc.CDCPitrGranularity_All,
				},
			},
			wantErr: false,
		},
		{
			name:    "db level - source and sink",
			level:   cdc.CDCPitrGranularity_DB,
			pattern: "db1:db2",
			dup:     make(map[string]struct{}),
			want: &cdc.PatternTuple{
				OriginString: "db1:db2",
				Source: cdc.PatternTable{
					Database: "db1",
					Table:    cdc.CDCPitrGranularity_All,
				},
				Sink: cdc.PatternTable{
					Database: "db2",
					Table:    cdc.CDCPitrGranularity_All,
				},
			},
			wantErr: false,
		},
		{
			name:    "table level - single table",
			level:   cdc.CDCPitrGranularity_Table,
			pattern: "db1.t1",
			dup:     make(map[string]struct{}),
			want: &cdc.PatternTuple{
				OriginString: "db1.t1",
				Source: cdc.PatternTable{
					Database: "db1",
					Table:    "t1",
				},
				Sink: cdc.PatternTable{
					Database: "db1",
					Table:    "t1",
				},
			},
			wantErr: false,
		},
		{
			name:    "table level - source and sink",
			level:   cdc.CDCPitrGranularity_Table,
			pattern: "db1.t1:db2.t2",
			dup:     make(map[string]struct{}),
			want: &cdc.PatternTuple{
				OriginString: "db1.t1:db2.t2",
				Source: cdc.PatternTable{
					Database: "db1",
					Table:    "t1",
				},
				Sink: cdc.PatternTable{
					Database: "db2",
					Table:    "t2",
				},
			},
			wantErr: false,
		},
		{
			name:    "invalid pattern - multiple colons",
			level:   cdc.CDCPitrGranularity_DB,
			pattern: "db1:db2:db3",
			dup:     make(map[string]struct{}),
			want:    nil,
			wantErr: true,
		},
		{
			name:    "no duplicate source",
			level:   cdc.CDCPitrGranularity_DB,
			pattern: "db1",
			dup:     map[string]struct{}{"db1": {}},
			want: &cdc.PatternTuple{
				OriginString: "db1",
				Source: cdc.PatternTable{
					Database: "db1",
					Table:    cdc.CDCPitrGranularity_All,
				},
				Sink: cdc.PatternTable{
					Database: "db1",
					Table:    cdc.CDCPitrGranularity_All,
				},
			},
			wantErr: false,
		},
		{
			name:    "duplicate source",
			level:   cdc.CDCPitrGranularity_DB,
			pattern: "db1",
			dup:     map[string]struct{}{"db1.*": {}},
			want:    nil,
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := CDCParseGranularityTuple(context.Background(), tt.level, tt.pattern, tt.dup)
			t.Logf("got: %v, err: %v", got, err)
			if tt.wantErr {
				assert.Error(t, err)
				return
			}
			assert.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestCDCCreateTaskOptions_handleLevel(t *testing.T) {
	opts := &CDCCreateTaskOptions{}
	err := opts.handleLevel(context.Background(), nil, nil, "db")
	assert.Error(t, err)

	req := &CDCCreateTaskRequest{
		Tables: "db1.t1:db2.t2,db1.t1:db4.t4",
	}
	level := cdc.CDCPitrGranularity_Table
	err = opts.handleLevel(context.Background(), nil, req, level)
	require.EqualError(t, err,
		"internal error: one db/table: db1.t1 can't be used as multi sources in a cdc task")
	require.NotContains(t, err.Error(), "invalid level")
}

func TestCDCCreateTaskOptions_handleFrequency(t *testing.T) {
	opts := &CDCCreateTaskOptions{}
	err := opts.handleFrequency(context.Background(), nil, nil, "db", "1m")
	assert.Error(t, err)

	req := &CDCCreateTaskRequest{
		Tables: "db1.t1:db2.t2,db1.t1:db4.t4",
	}
	level := cdc.CDCPitrGranularity_Table
	err = opts.handleFrequency(context.Background(), nil, req, level, "abc")
	assert.Error(t, err)
	err = opts.handleFrequency(context.Background(), nil, req, level, "1h")
	require.EqualError(t, err,
		"internal error: one db/table: db1.t1 can't be used as multi sources in a cdc task")
	require.NotContains(t, err.Error(), "invalid level")
}

func TestIsValidFrequency(t *testing.T) {
	tests := []struct {
		freq  string
		valid bool
	}{
		{"15m", true},
		{"1h", true},
		{"60h", true},

		{"", false},
		{"01m", false},
		{"001m", false},
		{"0m", false},
		{"00m", false},
		{"-1h", false},
		{"2.5h", false},
		{"1s", false},
		{"1", false},
		{"m", false},
		{"h", false},
		{"abc", false},
		{"10min", false},
		{" 1h", false},
		{"1h ", false},
		{"1H", false},
		{"1M", false},
		{"10000001m", false},
	}

	for _, tt := range tests {
		t.Run(tt.freq, func(t *testing.T) {
			if got := cdc.IsValidFrequency(tt.freq); got != tt.valid {
				t.Errorf("cdc.IsValidFrequency(%q) = %v, want %v", tt.freq, got, tt.valid)
			}
		})
	}
}

func TestTransformIntoHours(t *testing.T) {
	tests := []struct {
		input string
		want  int64
	}{
		{"15m", 1},
		{"30m", 1},
		{"59m", 1},
		{"60m", 1},
		{"61m", 2},
		{"120m", 2},
		{"121m", 3},

		{"1h", 1},
		{"24h", 24},

		{"", 0},
	}

	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			if got := cdc.FrequencyHours(tt.input); got != tt.want {
				t.Errorf("cdc.FrequencyHours(%q) = %d, want %d", tt.input, got, tt.want)
			}
		})
	}
}

// Test logCurrentWatermarks with successful query
func TestCDCTaskExecutor_logCurrentWatermarks_Success(t *testing.T) {
	mockIe := &mockLogWatermarksIe{
		hasError: false,
		rowCount: 2,
	}

	executor := &CDCTaskExecutor{
		ie: mockIe,
		spec: &task.CreateCdcDetails{
			TaskId: "test-task-id",
			Accounts: []*task.Account{
				{Id: 100},
			},
		},
		watermarkUpdater: &cdc.CDCWatermarkUpdater{},
	}

	// Should not panic and execute without error
	executor.logCurrentWatermarks("test_phase")
	assert.Equal(t, 1, mockIe.queryCallCount)
}

// Test logCurrentWatermarks with query error
func TestCDCTaskExecutor_logCurrentWatermarks_QueryError(t *testing.T) {
	mockIe := &mockLogWatermarksIe{
		hasError: true,
		rowCount: 0,
	}

	executor := &CDCTaskExecutor{
		ie: mockIe,
		spec: &task.CreateCdcDetails{
			TaskId: "test-task-id",
			Accounts: []*task.Account{
				{Id: 100},
			},
		},
		watermarkUpdater: &cdc.CDCWatermarkUpdater{},
	}

	// Should handle error gracefully without panic
	executor.logCurrentWatermarks("test_phase")
	assert.Equal(t, 1, mockIe.queryCallCount)
}

// Test logCurrentWatermarks with nil watermarkUpdater
func TestCDCTaskExecutor_logCurrentWatermarks_NilWatermarkUpdater(t *testing.T) {
	mockIe := &mockLogWatermarksIe{}

	executor := &CDCTaskExecutor{
		ie: mockIe,
		spec: &task.CreateCdcDetails{
			TaskId: "test-task-id",
			Accounts: []*task.Account{
				{Id: 100},
			},
		},
		watermarkUpdater: nil,
	}

	// Should return early without calling Query
	executor.logCurrentWatermarks("test_phase")
	assert.Equal(t, 0, mockIe.queryCallCount)
}

// Test logCurrentWatermarks with empty result
func TestCDCTaskExecutor_logCurrentWatermarks_EmptyResult(t *testing.T) {
	mockIe := &mockLogWatermarksIe{
		hasError: false,
		rowCount: 0,
	}

	executor := &CDCTaskExecutor{
		ie: mockIe,
		spec: &task.CreateCdcDetails{
			TaskId: "test-task-id",
			Accounts: []*task.Account{
				{Id: 100},
			},
		},
		watermarkUpdater: &cdc.CDCWatermarkUpdater{},
	}

	// Should handle empty result gracefully
	executor.logCurrentWatermarks("test_phase")
	assert.Equal(t, 1, mockIe.queryCallCount)
}

// Test Pause with watermarkUpdater ForceFlush success
func TestCDCTaskExecutor_Pause_WithWatermarkFlushSuccess(t *testing.T) {
	holdCh := make(chan int, 1)
	go func() {
		<-holdCh
	}()

	u, _ := cdc.InitCDCWatermarkUpdaterForTest(t)
	u.Start(context.Background())
	defer u.Stop()

	executor := &CDCTaskExecutor{
		activeRoutine:    cdc.NewCdcActiveRoutine(),
		watermarkUpdater: u,
		cnUUID:           "test-cn",
		runningReaders:   &sync.Map{},
		spec: &task.CreateCdcDetails{
			TaskId:   "task1",
			TaskName: "task1",
			Accounts: []*task.Account{
				{Id: 100},
			},
		},
		stateMachine: NewExecutorStateMachine(),
		holdCh:       holdCh,
		ie:           &mockLogWatermarksIe{hasError: false, rowCount: 1},
	}

	// Transition to Running state
	_ = executor.stateMachine.Transition(TransitionStart)
	_ = executor.stateMachine.Transition(TransitionStartSuccess)

	err := executor.Pause()
	assert.NoError(t, err)
	assert.Equal(t, StatePaused, executor.stateMachine.State())
}

func TestCDCTaskExecutor_Pause_RetriesForceFlushBeforePaused(t *testing.T) {
	holdCh := make(chan int, 1)
	flushCalls := 0
	u := cdc.NewCDCWatermarkUpdater(
		t.Name(),
		&mockLogWatermarksIe{hasError: false, rowCount: 1},
		cdc.WithCustomizedScheduleJob(func(job *cdc.UpdaterJob) error {
			flushCalls++
			if flushCalls == 1 {
				return moerr.NewInternalErrorNoCtx("force flush failed")
			}
			job.DoneWithResult(nil)
			return nil
		}),
	)

	executor := &CDCTaskExecutor{
		activeRoutine:    cdc.NewCdcActiveRoutine(),
		watermarkUpdater: u,
		cnUUID:           "test-cn",
		runningReaders:   &sync.Map{},
		spec: &task.CreateCdcDetails{
			TaskId:   "task1",
			TaskName: "task1",
			Accounts: []*task.Account{
				{Id: 100},
			},
		},
		stateMachine: NewExecutorStateMachine(),
		holdCh:       holdCh,
		ie:           &mockLogWatermarksIe{hasError: false, rowCount: 1},
	}
	require.NoError(t, executor.stateMachine.Transition(TransitionStart))
	require.NoError(t, executor.stateMachine.Transition(TransitionStartSuccess))

	err := executor.Pause()
	require.ErrorContains(t, err, "force flush failed")
	require.Equal(t, StatePausing, executor.stateMachine.State())
	require.Equal(t, 1, flushCalls)
	select {
	case <-holdCh:
		t.Fatal("pause should not release Start before ForceFlush succeeds")
	default:
	}

	require.NoError(t, executor.Pause())
	require.Equal(t, StatePaused, executor.stateMachine.State())
	require.Equal(t, 2, flushCalls)
	select {
	case <-holdCh:
	default:
		t.Fatal("pause should release Start after ForceFlush succeeds")
	}
}

// Mock IE for logCurrentWatermarks tests
type mockLogWatermarksIe struct {
	hasError       bool
	rowCount       uint64
	queryCallCount int
}

func (m *mockLogWatermarksIe) Exec(ctx context.Context, s string, options ie.SessionOverrideOptions) error {
	return nil
}

func (m *mockLogWatermarksIe) Query(ctx context.Context, s string, options ie.SessionOverrideOptions) ie.InternalExecResult {
	m.queryCallCount++
	return &mockLogWatermarksResult{
		hasError: m.hasError,
		rowCount: m.rowCount,
	}
}

func (m *mockLogWatermarksIe) ApplySessionOverride(options ie.SessionOverrideOptions) {
}

type mockLogWatermarksResult struct {
	hasError bool
	rowCount uint64
}

func (r *mockLogWatermarksResult) Error() error {
	if r.hasError {
		return moerr.NewInternalErrorNoCtx("mock query error")
	}
	return nil
}

func (r *mockLogWatermarksResult) ColumnCount() uint64 {
	return 3
}

func (r *mockLogWatermarksResult) Column(ctx context.Context, u uint64) (string, uint8, bool, error) {
	return "", 0, false, nil
}

func (r *mockLogWatermarksResult) RowCount() uint64 {
	return r.rowCount
}

func (r *mockLogWatermarksResult) Row(ctx context.Context, u uint64) ([]interface{}, error) {
	return []interface{}{"db_name", "table_name", "2024-01-01 00:00:00"}, nil
}

func (r *mockLogWatermarksResult) Value(ctx context.Context, u uint64, u2 uint64) (interface{}, error) {
	return "mock_value", nil
}

func (r *mockLogWatermarksResult) GetUint64(ctx context.Context, u uint64, u2 uint64) (uint64, error) {
	return 0, nil
}

func (r *mockLogWatermarksResult) GetFloat64(ctx context.Context, u uint64, u2 uint64) (float64, error) {
	return 0, nil
}

func (r *mockLogWatermarksResult) GetString(ctx context.Context, row uint64, col uint64) (string, error) {
	if col == 0 {
		return "test_db", nil
	} else if col == 1 {
		return "test_table", nil
	}
	return "2024-01-01 00:00:00.000000", nil
}
