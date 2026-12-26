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

package sqlintegration

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/incrservice"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	sqlplan "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

// TestSchemaEvolutionPR2b1EndToEnd verifies the full PR 2b.1 contract on a real
// single-CN MatrixOne cluster:
//   - A1-Keep CLONE / RESTORE lineage inheritance (SchemaEvolved, exact column
//     Seqnums, and NextColSeqnum) across single-PK, composite-PK, and Fake-PK
//     evolved tables, same-txn DELETE + chained CLONE, and cross-checkpoint +
//     dropped-source snapshot CLONE, while plain CREATE TABLE LIKE resets to dense.
//   - DUMP TABLE / METADATA ONLY / LOAD TABLE rejection before filesystem or
//     catalog side effects, plus the ALTER TABLE ... ALGORITHM=COPY escape hatch.
//   - Strict CREATE INDEX / ALTER TABLE ADD INDEX whitelist (Default/BTREE and
//     UNIQUE pass with multi-NULL and NULL<->non-NULL updates; RTREE, MASTER,
//     FULLTEXT, FULLTEXT2, IVFFLAT, and HNSW are rejected without implicit COPY;
//     functional index runs COPY and clears SchemaEvolved).
func TestSchemaEvolutionPR2b1EndToEnd(t *testing.T) {
	runSQLIntegration(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()

		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		svc := cn.RawService().(cnservice.Service)
		port := cn.GetServiceConfig().CN.Frontend.Port

		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", port))
		require.NoError(t, err)
		defer db.Close()

		const testDB = "se_pr2b1_db"
		const snapName = "se_pr2b1_snap"
		_, err = db.ExecContext(ctx, "drop snapshot if exists "+snapName)
		require.NoError(t, err)
		_, err = db.ExecContext(ctx, "drop database if exists "+testDB)
		require.NoError(t, err)
		_, err = db.ExecContext(ctx, "create database "+testDB)
		require.NoError(t, err)
		defer cleanupSQLIntegration(t, cn,
			"drop snapshot if exists "+snapName,
			"drop database if exists "+testDB,
		)

		mustExec := func(tb testing.TB, q string) {
			tb.Helper()
			_, execErr := db.ExecContext(ctx, q)
			require.NoErrorf(tb, execErr, "sql failed: %s", q)
		}

		queryRows := func(tb testing.TB, q string, cols int) [][]string {
			tb.Helper()
			rows, qErr := db.QueryContext(ctx, q)
			require.NoErrorf(tb, qErr, "query failed: %s", q)
			defer rows.Close()
			var out [][]string
			for rows.Next() {
				raw := make([]sql.NullString, cols)
				ptrs := make([]any, cols)
				for i := range raw {
					ptrs[i] = &raw[i]
				}
				require.NoError(tb, rows.Scan(ptrs...))
				row := make([]string, cols)
				for i, v := range raw {
					if v.Valid {
						row[i] = v.String
					} else {
						row[i] = "<NULL>"
					}
				}
				out = append(out, row)
			}
			require.NoError(tb, rows.Err())
			return out
		}

		tableExtraAndSeqnums := func(tb testing.TB, tblName string) (*api.SchemaExtra, map[string]uint16) {
			tb.Helper()
			var rawExtra []byte
			err := db.QueryRowContext(ctx,
				fmt.Sprintf("select extra_info from mo_catalog.mo_tables where reldatabase = '%s' and relname = '%s'", testDB, tblName),
			).Scan(&rawExtra)
			require.NoError(tb, err)
			extra := api.MustUnmarshalTblExtra(rawExtra)

			rows, err := db.QueryContext(ctx,
				fmt.Sprintf("select attname, attr_seqnum from mo_catalog.mo_columns where att_database = '%s' and att_relname = '%s' order by attnum", testDB, tblName),
			)
			require.NoError(tb, err)
			defer rows.Close()
			seqs := make(map[string]uint16)
			for rows.Next() {
				var name string
				var seq uint16
				require.NoError(tb, rows.Scan(&name, &seq))
				seqs[name] = seq
			}
			require.NoError(tb, rows.Err())
			return extra, seqs
		}

		createEvolvedTableFromSQL := func(name, createBody string, orderedColNames []string, seqByCol map[string]uint32, nextColSeqnum uint32) {
			t.Helper()
			seedName := name + "_seed"
			mustExec(t, fmt.Sprintf("create table %s.%s %s", testDB, seedName, createBody))

			sysCtx := defines.AttachAccountId(ctx, catalog.System_Account)
			readOp, err := svc.GetTxnClient().New(sysCtx, svc.GetTxnClient().GetLatestCommitTS())
			require.NoError(t, err)
			defer func() {
				if readOp != nil {
					_ = readOp.Rollback(sysCtx)
				}
			}()
			require.NoError(t, svc.GetEngine().New(sysCtx, readOp))
			seedDB, err := svc.GetEngine().Database(sysCtx, testDB, readOp)
			require.NoError(t, err)
			seedRel, err := seedDB.Relation(sysCtx, seedName, nil)
			require.NoError(t, err)
			def := sqlplan.DeepCopyTableDef(seedRel.GetTableDef(sysCtx), true)
			require.NoError(t, readOp.Commit(sysCtx))
			readOp = nil
			mustExec(t, fmt.Sprintf("drop table %s.%s", testDB, seedName))

			// Strip __mo_rowid and reorder/assign evolved seqnums to match an
			// authentic post-evolution physical layout (user columns first,
			// followed by trailing hidden PK column with lower seqnum).
			byName := make(map[string]*plan.ColDef, len(def.Cols))
			for _, col := range def.Cols {
				if col.Name == catalog.Row_ID {
					continue
				}
				byName[col.Name] = col
			}
			cols := make([]*plan.ColDef, 0, len(orderedColNames))
			def.Name2ColIndex = make(map[string]int32, len(orderedColNames))
			for i, colName := range orderedColNames {
				col, ok := byName[colName]
				require.Truef(t, ok, "seed table %s missing column %s", seedName, colName)
				col.Seqnum = seqByCol[colName]
				cols = append(cols, col)
				def.Name2ColIndex[col.Name] = int32(i)
			}
			def.Name = name
			def.Cols = cols
			def.FeatureFlag |= features.SchemaEvolved
			if def.Pkey != nil && def.Pkey.CompPkeyCol != nil {
				if seq, ok := seqByCol[catalog.CPrimaryKeyColName]; ok {
					def.Pkey.CompPkeyCol.Seqnum = seq
				}
			}
			for _, d := range def.Defs {
				if props := d.GetProperties(); props != nil {
					for _, p := range props.Properties {
						if p.Key == catalog.SystemRelAttr_CreateSQL {
							p.Value = strings.Replace(p.Value, seedName, name, 1)
						}
					}
				}
			}

			txnOp, err := svc.GetTxnClient().New(sysCtx, svc.GetTxnClient().GetLatestCommitTS())
			require.NoError(t, err)
			require.NoError(t, svc.GetEngine().New(sysCtx, txnOp))
			defer func() {
				if txnOp != nil {
					_ = txnOp.Rollback(sysCtx)
				}
			}()
			dbObj, err := svc.GetEngine().Database(sysCtx, testDB, txnOp)
			require.NoError(t, err)
			exeCols := engine.PlanColsToExeCols(def.Cols)
			exeDefs, extra, err := engine.PlanDefsToExeDefs(def)
			require.NoError(t, err)
			if nextColSeqnum > extra.NextColSeqnum {
				extra.NextColSeqnum = nextColSeqnum
			}
			require.NoError(t, dbObj.Create(sysCtx, name, append(exeCols, exeDefs...)))
			rel, relErr := dbObj.Relation(sysCtx, name, nil)
			require.NoError(t, relErr)
			def.TblId = rel.GetTableID(sysCtx)
			if autoCols := incrservice.GetAutoColumnFromDef(def); len(autoCols) > 0 {
				require.NoError(t, incrservice.GetAutoIncrementService(svc.ID()).Create(sysCtx, def.TblId, autoCols, txnOp))
			}
			require.NoError(t, txnOp.Commit(sysCtx))
			txnOp = nil
		}

		// 1. Composite-PK evolved table: [a(seq=0), b(seq=1), extra(seq=5), __mo_cpkey_col(seq=2)] with NextColSeqnum=7.
		createEvolvedTableFromSQL(
			"evolved_cpk",
			"(a int not null, b int not null, extra varchar(64) default null, primary key (a, b))",
			[]string{"a", "b", "extra", catalog.CPrimaryKeyColName},
			map[string]uint32{"a": 0, "b": 1, "extra": 5, catalog.CPrimaryKeyColName: 2},
			7,
		)
		mustExec(t, fmt.Sprintf("insert into %s.evolved_cpk values (1, 10, null), (2, 20, 'v2'), (3, 30, 'v3')", testDB))
		mustExec(t, fmt.Sprintf("select mo_ctl('dn', 'flush', '%s.evolved_cpk')", testDB))
		mustExec(t, fmt.Sprintf("delete from %s.evolved_cpk where a = 2 and b = 20", testDB))
		mustExec(t, "select mo_ctl('dn', 'checkpoint', '')")

		// 2. Fake-PK evolved table: [k(seq=0), extra(seq=4), __mo_fake_pk_col(seq=1)] with NextColSeqnum=6.
		createEvolvedTableFromSQL(
			"evolved_fakepk",
			"(k int default null, extra varchar(64) default null)",
			[]string{"k", "extra", catalog.FakePrimaryKeyColName},
			map[string]uint32{"k": 0, "extra": 4, catalog.FakePrimaryKeyColName: 1},
			6,
		)
		mustExec(t, fmt.Sprintf("insert into %s.evolved_fakepk values (10, null), (20, 'keep')", testDB))
		mustExec(t, fmt.Sprintf("select mo_ctl('dn', 'flush', '%s.evolved_fakepk')", testDB))

		// 3. Single-PK evolved table with columns for index whitelist testing (bigint PK so HNSW reaches whitelist check).
		createEvolvedTableFromSQL(
			"evolved_idx",
			"(id bigint not null primary key, body varchar(64) default null, vec vecf32(3) default null, geo geometry default null, extra varchar(64) default null)",
			[]string{"id", "body", "vec", "geo", "extra"},
			map[string]uint32{"id": 0, "body": 1, "vec": 2, "geo": 3, "extra": 6},
			8,
		)
		mustExec(t, fmt.Sprintf("insert into %s.evolved_idx values (1, 'hello world', '[1,2,3]', ST_GeomFromText('POINT(1 1)'), null), (2, 'matrix one', '[4,5,6]', ST_GeomFromText('POINT(2 2)'), null), (3, 'schema evol', '[7,8,9]', ST_GeomFromText('POINT(3 3)'), 'alpha')", testDB))
		mustExec(t, fmt.Sprintf("select mo_ctl('dn', 'flush', '%s.evolved_idx')", testDB))

		// --- Subtest A: A1-Keep CLONE / LIKE / chained CLONE / snapshot + drop + checkpoint ---
		t.Run("A1Keep_clone_restore_and_like", func(t *testing.T) {
			srcMetaRows := queryRows(t, fmt.Sprintf("select object_name from metadata_scan('%s.evolved_cpk', 'extra') g", testDB), 1)
			require.NotEmpty(t, srcMetaRows)
			// Composite-PK CLONE preserves SchemaEvolved, Seqnums, NextColSeqnum,
			// and immediately materializes a fresh persisted S3 object (A1-Keep, no flush needed).
			mustExec(t, fmt.Sprintf("create table %s.cpk_clone clone %s.evolved_cpk", testDB, testDB))
			extra, seqs := tableExtraAndSeqnums(t, "cpk_clone")
			require.True(t, features.IsSchemaEvolved(extra.FeatureFlag))
			require.Equal(t, uint32(7), extra.NextColSeqnum)
			require.Equal(t, uint16(0), seqs["a"])
			require.Equal(t, uint16(1), seqs["b"])
			require.Equal(t, uint16(2), seqs[catalog.CPrimaryKeyColName])
			require.Equal(t, uint16(5), seqs["extra"])
			require.Equal(t, [][]string{{"1", "10", "<NULL>"}, {"3", "30", "v3"}},
				queryRows(t, fmt.Sprintf("select a, b, extra from %s.cpk_clone order by a", testDB), 3))
			cloneMetaRows := queryRows(t, fmt.Sprintf("select object_name, rows_cnt, null_cnt from metadata_scan('%s.cpk_clone', 'extra') g", testDB), 3)
			require.Len(t, cloneMetaRows, 1, "A1-Keep evolved clone must immediately materialize into a fresh persisted S3 object")
			require.NotEqual(t, srcMetaRows[0][0], cloneMetaRows[0][0], "evolved clone must not zero-copy share source object")
			require.Equal(t, "2", cloneMetaRows[0][1])
			require.Equal(t, "1", cloneMetaRows[0][2])

			// Fake-PK CLONE preserves SchemaEvolved, Seqnums, and NextColSeqnum.
			mustExec(t, fmt.Sprintf("create table %s.fakepk_clone clone %s.evolved_fakepk", testDB, testDB))
			fExtra, fSeqs := tableExtraAndSeqnums(t, "fakepk_clone")
			require.True(t, features.IsSchemaEvolved(fExtra.FeatureFlag))
			require.Equal(t, uint32(6), fExtra.NextColSeqnum)
			require.Equal(t, uint16(4), fSeqs["extra"])
			require.Equal(t, [][]string{{"10", "<NULL>"}, {"20", "keep"}},
				queryRows(t, fmt.Sprintf("select k, extra from %s.fakepk_clone order by k", testDB), 2))

			// Plain CREATE TABLE ... LIKE does NOT inherit SchemaEvolved and resets dense Seqnums.
			mustExec(t, fmt.Sprintf("create table %s.cpk_like like %s.evolved_cpk", testDB, testDB))
			likeExtra, likeSeqs := tableExtraAndSeqnums(t, "cpk_like")
			require.False(t, features.IsSchemaEvolved(likeExtra.FeatureFlag))
			require.Equal(t, uint16(2), likeSeqs["extra"])

			// Same-transaction DELETE + chained CLONE (c1 -> c2).
			conn, err := db.Conn(ctx)
			require.NoError(t, err)
			defer conn.Close()
			_, err = conn.ExecContext(ctx, "begin")
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, fmt.Sprintf("delete from %s.cpk_clone where a = 1 and b = 10", testDB))
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, fmt.Sprintf("create table %s.cpk_chain1 clone %s.cpk_clone", testDB, testDB))
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, fmt.Sprintf("create table %s.cpk_chain2 clone %s.cpk_chain1", testDB, testDB))
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, "commit")
			require.NoError(t, err)
			require.Equal(t, [][]string{{"3", "30", "v3"}},
				queryRows(t, fmt.Sprintf("select a, b, extra from %s.cpk_chain2 order by a", testDB), 3))
			chainExtra, chainSeqs := tableExtraAndSeqnums(t, "cpk_chain2")
			require.True(t, features.IsSchemaEvolved(chainExtra.FeatureFlag))
			require.Equal(t, uint16(5), chainSeqs["extra"])

			// Cross-checkpoint + dropped-source snapshot CLONE and RESTORE TABLE.
			mustExec(t, "create snapshot "+snapName+" for account")
			mustExec(t, fmt.Sprintf("drop table %s.evolved_cpk", testDB))
			mustExec(t, "select mo_ctl('dn', 'checkpoint', '')")
			mustExec(t, fmt.Sprintf("create table %s.cpk_from_snap clone %s.evolved_cpk {snapshot = '%s'}", testDB, testDB, snapName))
			snapExtra, snapSeqs := tableExtraAndSeqnums(t, "cpk_from_snap")
			require.True(t, features.IsSchemaEvolved(snapExtra.FeatureFlag))
			require.Equal(t, uint32(7), snapExtra.NextColSeqnum)
			require.Equal(t, uint16(5), snapSeqs["extra"])
			require.Equal(t, uint16(2), snapSeqs[catalog.CPrimaryKeyColName])
			require.Equal(t, [][]string{{"1", "10", "<NULL>"}, {"3", "30", "v3"}},
				queryRows(t, fmt.Sprintf("select a, b, extra from %s.cpk_from_snap order by a", testDB), 3))

			mustExec(t, fmt.Sprintf("restore table %s.evolved_cpk {snapshot = '%s'}", testDB, snapName))
			restoredExtra, restoredSeqs := tableExtraAndSeqnums(t, "evolved_cpk")
			require.True(t, features.IsSchemaEvolved(restoredExtra.FeatureFlag))
			require.Equal(t, uint32(7), restoredExtra.NextColSeqnum)
			require.Equal(t, uint16(5), restoredSeqs["extra"])
			require.Equal(t, uint16(2), restoredSeqs[catalog.CPrimaryKeyColName])
			require.Equal(t, [][]string{{"1", "10", "<NULL>"}, {"3", "30", "v3"}},
				queryRows(t, fmt.Sprintf("select a, b, extra from %s.evolved_cpk order by a", testDB), 3))
		})

		// --- Subtest B: DUMP TABLE / LOAD TABLE rejection before side effects + ALGORITHM=COPY escape hatch ---
		t.Run("dump_load_rejection_and_copy_escape_hatch", func(t *testing.T) {
			// Self-contained evolved table so subtest B can run independently.
			createEvolvedTableFromSQL(
				"evolved_dump",
				"(a int not null, b int not null, extra varchar(64) default null, primary key (a, b))",
				[]string{"a", "b", "extra", catalog.CPrimaryKeyColName},
				map[string]uint32{"a": 0, "b": 1, "extra": 5, catalog.CPrimaryKeyColName: 2},
				7,
			)
			mustExec(t, fmt.Sprintf("insert into %s.evolved_dump values (1, 10, null), (3, 30, 'v3')", testDB))
			mustExec(t, fmt.Sprintf("select mo_ctl('dn', 'flush', '%s.evolved_dump')", testDB))

			noDir1 := filepath.Join(t.TempDir(), "evolved_dump_should_not_exist")
			_, err := db.ExecContext(ctx, fmt.Sprintf("dump table %s.evolved_dump to '%s'", testDB, noDir1))
			require.Error(t, err)
			require.Contains(t, err.Error(), "ALGORITHM=COPY")
			_, statErr := os.Stat(noDir1)
			require.True(t, os.IsNotExist(statErr), "rejected DUMP TABLE must not create output dir")

			noDir2 := filepath.Join(t.TempDir(), "evolved_dump_meta_should_not_exist")
			_, err = db.ExecContext(ctx, fmt.Sprintf("dump table %s.evolved_dump to '%s' metadata only", testDB, noDir2))
			require.Error(t, err)
			require.Contains(t, err.Error(), "ALGORITHM=COPY")
			_, statErr = os.Stat(noDir2)
			require.True(t, os.IsNotExist(statErr), "rejected METADATA ONLY DUMP TABLE must not create output dir")

			// LOAD TABLE into an existing evolved table rejects before opening files.
			_, err = db.ExecContext(ctx, fmt.Sprintf("load table %s.evolved_dump from '%s'", testDB, filepath.Join(t.TempDir(), "missing")))
			require.Error(t, err)
			require.Contains(t, err.Error(), "ALGORITHM=COPY")

			// Explicit escape hatch: ALTER TABLE ... ALGORITHM=COPY clears SchemaEvolved and enables DUMP/LOAD.
			mustExec(t, fmt.Sprintf("alter table %s.evolved_dump algorithm=copy", testDB))
			copiedExtra, copiedSeqs := tableExtraAndSeqnums(t, "evolved_dump")
			require.False(t, features.IsSchemaEvolved(copiedExtra.FeatureFlag))
			require.Equal(t, uint16(2), copiedSeqs["extra"])

			mustExec(t, fmt.Sprintf("select mo_ctl('dn', 'flush', '%s.evolved_dump')", testDB))
			validDumpDir := filepath.Join(t.TempDir(), "valid_dump")
			mustExec(t, fmt.Sprintf("dump table %s.evolved_dump to '%s'", testDB, validDumpDir))
			mustExec(t, fmt.Sprintf("load table %s.evolved_dump_loaded from '%s'", testDB, validDumpDir))
			require.Equal(t, [][]string{{"1", "10", "<NULL>"}, {"3", "30", "v3"}},
				queryRows(t, fmt.Sprintf("select a, b, extra from %s.evolved_dump_loaded order by a", testDB), 3))
		})

		// --- Subtest C: Post-evolution CREATE INDEX / ALTER ADD INDEX strict whitelist ---
		t.Run("create_index_strict_whitelist_and_dml", func(t *testing.T) {
			// Allowed: Default secondary index, explicit BTREE via ALTER, TYPE BTREE UNIQUE, and UNIQUE index on added tail column.
			mustExec(t, fmt.Sprintf("create index idx_extra on %s.evolved_idx (extra)", testDB))
			mustExec(t, fmt.Sprintf("alter table %s.evolved_idx add index idx_body_bt (body) using btree", testDB))
			mustExec(t, fmt.Sprintf("alter table %s.evolved_idx add unique index uk_body_type_bt type btree (body)", testDB))
			mustExec(t, fmt.Sprintf("create unique index uk_extra on %s.evolved_idx (extra)", testDB))

			// Table must remain evolved (no implicit COPY rewrite) and all 4 indexes must exist in catalog.
			idxExtra, _ := tableExtraAndSeqnums(t, "evolved_idx")
			require.True(t, features.IsSchemaEvolved(idxExtra.FeatureFlag))
			indexRowsBefore := queryRows(t, fmt.Sprintf(
				"select distinct name, algo from mo_catalog.mo_indexes where table_id = (select rel_id from mo_catalog.mo_tables where reldatabase = '%s' and relname = 'evolved_idx') order by name",
				testDB,
			), 2)
			require.Equal(t, [][]string{{"idx_body_bt", ""}, {"idx_extra", ""}, {"uk_body_type_bt", ""}, {"uk_extra", ""}}, indexRowsBefore)
			hiddenTablesBefore := queryRows(t, fmt.Sprintf(
				"select count(*) from mo_catalog.mo_tables where reldatabase = '%s' and relname like '__mo_index_%%'",
				testDB,
			), 1)

			// Backfilled UNIQUE index must enforce uniqueness on existing non-NULL 'alpha',
			// while allowing multiple NULLs.
			_, dupErr := db.ExecContext(ctx, fmt.Sprintf("insert into %s.evolved_idx values (99, 'dup', '[1,1,1]', ST_GeomFromText('POINT(9 9)'), 'alpha')", testDB))
			require.Error(t, dupErr, "backfilled UNIQUE index must reject duplicate non-NULL value")
			require.Contains(t, dupErr.Error(), "Duplicate entry")

			// Multi-NULL rows coexist in UNIQUE index, NULL <-> non-NULL updates remove old index
			// entries and maintain new ones cleanly.
			mustExec(t, fmt.Sprintf("insert into %s.evolved_idx values (4, 'null row', '[1,1,1]', ST_GeomFromText('POINT(4 4)'), null)", testDB))
			mustExec(t, fmt.Sprintf("update %s.evolved_idx set extra = 'beta' where id = 1", testDB))
			mustExec(t, fmt.Sprintf("update %s.evolved_idx set extra = null where id = 3", testDB))
			// Old value 'alpha' was removed from UNIQUE index -> lookup returns 0 rows and 'alpha' can be reused.
			require.Empty(t, queryRows(t, fmt.Sprintf("select id from %s.evolved_idx where extra = 'alpha'", testDB), 1))
			// New value 'beta' is uniquely enforced and readable via both index-only and back-table projections.
			_, dupBetaErr := db.ExecContext(ctx, fmt.Sprintf("insert into %s.evolved_idx values (100, 'dup beta', '[1,1,1]', ST_GeomFromText('POINT(9 9)'), 'beta')", testDB))
			require.Error(t, dupBetaErr)
			require.Contains(t, dupBetaErr.Error(), "Duplicate entry")
			require.Equal(t, [][]string{{"beta"}},
				queryRows(t, fmt.Sprintf("select extra from %s.evolved_idx where extra = 'beta'", testDB), 1))
			require.Equal(t, [][]string{{"1", "hello world", "beta"}},
				queryRows(t, fmt.Sprintf("select id, body, extra from %s.evolved_idx where extra = 'beta'", testDB), 3))
			require.Equal(t, [][]string{{"2"}, {"3"}, {"4"}},
				queryRows(t, fmt.Sprintf("select id from %s.evolved_idx where extra is null order by id", testDB), 1))
			// Verify the hidden unique index table itself holds exactly the single live non-NULL key ('beta').
			ukTableNameRows := queryRows(t, fmt.Sprintf(
				"select index_table_name from mo_catalog.mo_indexes where name = 'uk_extra' and table_id = (select rel_id from mo_catalog.mo_tables where reldatabase = '%s' and relname = 'evolved_idx')",
				testDB,
			), 1)
			require.Len(t, ukTableNameRows, 1)
			require.Equal(t, [][]string{{"1"}},
				queryRows(t, fmt.Sprintf("select count(*) from %s.`%s`", testDB, ukTableNameRows[0][0]), 1),
				"UNIQUE index table must hold exact single non-NULL entry after backfill and NULL<->non-NULL updates")

			// Rejected index families across CREATE INDEX, CREATE UNIQUE INDEX, trailing/prefix USING,
			// ALTER TABLE ADD INDEX/UNIQUE/CONSTRAINT, and multi-action COPY-bypass attempts.
			rejectedDDLs := []string{
				fmt.Sprintf("create spatial index idx_sp on %s.evolved_idx (geo)", testDB),
				fmt.Sprintf("create index idx_rt on %s.evolved_idx (geo) using rtree", testDB),
				fmt.Sprintf("alter table %s.evolved_idx add index idx_rt2 using rtree (geo)", testDB),
				fmt.Sprintf("create index idx_master on %s.evolved_idx (body, extra) using master", testDB),
				fmt.Sprintf("alter table %s.evolved_idx add index idx_master2 using master (body, extra)", testDB),
				fmt.Sprintf("alter table %s.evolved_idx add index idx_master_tail (body) using master", testDB),
				fmt.Sprintf("create unique index uk_master using master on %s.evolved_idx (body)", testDB),
				fmt.Sprintf("create unique index uk_hash on %s.evolved_idx (body) using hash", testDB),
				fmt.Sprintf("alter table %s.evolved_idx add unique index uk_type_master type master (body)", testDB),
				fmt.Sprintf("alter table %s.evolved_idx add constraint uk_type_rt unique index ix_type_rt type rtree (body)", testDB),
				fmt.Sprintf("alter table %s.evolved_idx add constraint uk_rt unique using rtree (body)", testDB),
				fmt.Sprintf("alter table %s.evolved_idx add column extra2 int, add index idx_multi_master using master (body)", testDB),
				fmt.Sprintf("alter table %s.evolved_idx add column extra2 int, add unique index uk_multi_type_master type master (body)", testDB),
				fmt.Sprintf("create fulltext index idx_ft on %s.evolved_idx (body)", testDB),
				fmt.Sprintf("alter table %s.evolved_idx add fulltext index idx_ft2 (body)", testDB),
				fmt.Sprintf("create fulltext2 index idx_ftv2 on %s.evolved_idx (body)", testDB),
				fmt.Sprintf("create index idx_ivf using ivfflat on %s.evolved_idx (vec) lists=1 op_type 'vector_l2_ops'", testDB),
				fmt.Sprintf("alter table %s.evolved_idx add index idx_ivf2 using ivfflat (vec) lists=1 op_type 'vector_l2_ops'", testDB),
				fmt.Sprintf("create index idx_hnsw using hnsw on %s.evolved_idx (vec) m=8 ef_construction=16 ef_search=16 op_type 'vector_l2_ops'", testDB),
			}
			for _, ddl := range rejectedDDLs {
				_, err := db.ExecContext(ctx, ddl)
				require.Errorf(t, err, "expected rejection for: %s", ddl)
				require.Truef(t, strings.Contains(err.Error(), "ALGORITHM=COPY") || strings.Contains(err.Error(), "schema-evolved"),
					"expected schema-evolved rejection for %q, got: %v", ddl, err)
			}

			// Stored-procedure CALL (including typed PREPARE ... FROM ALTER TABLE) and
			// top-level PREPARE must enforce the same strict whitelist without losing
			// trailing USING or UNIQUE TYPE/USING algorithms.
			mustExec(t, fmt.Sprintf("create procedure %s.sp_idx_master() 'begin alter table %s.evolved_idx add index ix_sp_master(body) using master; end'", testDB, testDB))
			mustExec(t, fmt.Sprintf("create procedure %s.sp_uk_master() 'begin alter table %s.evolved_idx add unique index uk_sp_master(body) using master; end'", testDB, testDB))
			mustExec(t, fmt.Sprintf("create procedure %s.sp_uk_type_rtree() 'begin alter table %s.evolved_idx add unique index uk_sp_rtree type rtree (body); end'", testDB, testDB))
			mustExec(t, fmt.Sprintf("create procedure %s.sp_prep_typed_master() 'begin prepare s from alter table %s.evolved_idx add index ix_sp_prep_master(body) using master; execute s; deallocate prepare s; end'", testDB, testDB))
			mustExec(t, fmt.Sprintf("create procedure %s.sp_prep_typed_uk_rtree() 'begin prepare s from alter table %s.evolved_idx add unique index uk_sp_prep_rtree type rtree (body); execute s; deallocate prepare s; end'", testDB, testDB))
			for _, callSQL := range []string{
				fmt.Sprintf("call %s.sp_idx_master()", testDB),
				fmt.Sprintf("call %s.sp_uk_master()", testDB),
				fmt.Sprintf("call %s.sp_uk_type_rtree()", testDB),
				fmt.Sprintf("call %s.sp_prep_typed_master()", testDB),
				fmt.Sprintf("call %s.sp_prep_typed_uk_rtree()", testDB),
			} {
				_, err := db.ExecContext(ctx, callSQL)
				require.Errorf(t, err, "expected stored-procedure rejection for: %s", callSQL)
				require.Truef(t, strings.Contains(err.Error(), "ALGORITHM=COPY") || strings.Contains(err.Error(), "schema-evolved"),
					"expected schema-evolved rejection for %q, got: %v", callSQL, err)
			}

			// PREPARE must also reject disallowed trailing USING on evolved tables
			// (MatrixOne plans the prepared DDL at PREPARE time).
			conn, err := db.Conn(ctx)
			require.NoError(t, err)
			defer conn.Close()
			_, prepErr := conn.ExecContext(ctx, fmt.Sprintf("prepare stmt_evolved_master from 'alter table %s.evolved_idx add index ix_prep_master(body) using master'", testDB))
			require.Error(t, prepErr)
			require.Truef(t, strings.Contains(prepErr.Error(), "ALGORITHM=COPY") || strings.Contains(prepErr.Error(), "schema-evolved"),
				"expected schema-evolved rejection for PREPARE, got: %v", prepErr)

			// Confirm zero implicit COPY and zero leftover index catalog/hidden-table residue.
			stillEvolved, _ := tableExtraAndSeqnums(t, "evolved_idx")
			require.True(t, features.IsSchemaEvolved(stillEvolved.FeatureFlag))
			indexRowsAfter := queryRows(t, fmt.Sprintf(
				"select distinct name, algo from mo_catalog.mo_indexes where table_id = (select rel_id from mo_catalog.mo_tables where reldatabase = '%s' and relname = 'evolved_idx') order by name",
				testDB,
			), 2)
			require.Equal(t, indexRowsBefore, indexRowsAfter, "rejected index DDLs must leave zero catalog residue")
			hiddenTablesAfter := queryRows(t, fmt.Sprintf(
				"select count(*) from mo_catalog.mo_tables where reldatabase = '%s' and relname like '__mo_index_%%'",
				testDB,
			), 1)
			require.Equal(t, hiddenTablesBefore, hiddenTablesAfter, "rejected index DDLs must leave zero hidden index tables")

			// Positive stored-procedure controls:
			// 1. Allowed trailing USING BTREE succeeds in-place and keeps SchemaEvolved intact.
			mustExec(t, fmt.Sprintf("create procedure %s.sp_idx_btree() 'begin alter table %s.evolved_idx add index ix_sp_btree(body) using btree; end'", testDB, testDB))
			mustExec(t, fmt.Sprintf("call %s.sp_idx_btree()", testDB))
			afterSPBtree, _ := tableExtraAndSeqnums(t, "evolved_idx")
			require.True(t, features.IsSchemaEvolved(afterSPBtree.FeatureFlag))

			// 2. Repeated anonymous ALTER TABLE ADD INDEX inside a stored-procedure
			//    loop must parse a fresh mutable AST each iteration (auto-naming v, v_2).
			mustExec(t, fmt.Sprintf("create table %s.ordinary_loop_idx (id int primary key, v int)", testDB))
			mustExec(t, fmt.Sprintf("create procedure %s.sp_loop_anon_idx() 'begin declare i int default 0; while i < 2 do alter table %s.ordinary_loop_idx add index (v); set i = i + 1; end while; end'", testDB, testDB))
			mustExec(t, fmt.Sprintf("call %s.sp_loop_anon_idx()", testDB))
			loopIdxNames := queryRows(t, fmt.Sprintf(
				"select distinct name from mo_catalog.mo_indexes where table_id = (select rel_id from mo_catalog.mo_tables where reldatabase = '%s' and relname = 'ordinary_loop_idx') order by name",
				testDB,
			), 1)
			require.Equal(t, [][]string{{"PRIMARY"}, {"v"}, {"v_2"}}, loopIdxNames)

			// Functional index runs COPY rewrite and exits evolved mode cleanly.
			mustExec(t, fmt.Sprintf("create index idx_fn on %s.evolved_idx ((id + 1))", testDB))
			afterFn, _ := tableExtraAndSeqnums(t, "evolved_idx")
			require.False(t, features.IsSchemaEvolved(afterFn.FeatureFlag))
		})
	})
}
