// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package issues

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	pbtxn "github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/stretchr/testify/require"
)

func TestRestrictedInstantAddTwoCNs(t *testing.T) {
	runAuthenticatedClusterTest(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 180*time.Second)
		defer cancel()
		open := func(idx int) *sql.Conn {
			t.Helper()
			cn, err := cluster.GetCNService(idx)
			require.NoError(t, err)
			db, err := sql.Open("mysql", issue27487DSN(cn.GetServiceConfig().CN.Frontend.Port))
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })
			conn, err := db.Conn(ctx)
			require.NoError(t, err)
			t.Cleanup(func() { _ = conn.Close() })
			return conn
		}
		cn1 := open(0)
		exec := func(conn *sql.Conn, stmt string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, stmt)
			require.NoError(t, err, stmt)
		}
		cleanupAll := func(c context.Context, failOnErr bool) {
			for _, stmt := range []string{
				"drop cdc if exists instant_add_cdc",
				"drop cdc if exists instant_add_rejected_cdc",
				"drop cdc if exists instant_add_waiting_cdc",
				"drop pitr if exists instant_add_cdc_pitr",
				"drop publication if exists instant_add_pub",
				"drop publication if exists instant_add_pub_all",
				"drop publication if exists instant_add_view_pub",
				"drop snapshot if exists instant_add_snapshot",
				"drop snapshot if exists instant_gap_snapshot",
				"drop database if exists instant_add_pr2_target",
				"drop database if exists instant_add_view_db",
				"drop database if exists instant_add_pr2",
				"drop account if exists instant_add_subscriber",
			} {
				if _, err := cn1.ExecContext(c, stmt); err != nil && failOnErr {
					t.Errorf("cleanup %s failed: %v", stmt, err)
				}
			}
			// Always reset the global switch independently of prior DDL cleanup.
			if _, err := cn1.ExecContext(c, "set global enable_instant_add_column=0"); err != nil && failOnErr {
				t.Errorf("cleanup switch reset failed: %v", err)
			}
		}
		cleanupAll(ctx, false)
		defer func() {
			cleanup, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			cleanupAll(cleanup, true)
		}()
		exec(cn1, "create database instant_add_pr2")
		exec(cn1, "set global enable_instant_add_column=1")
		exec(cn1, "create table instant_add_pr2.base (a int primary key)")
		exec(cn1, "insert into instant_add_pr2.base values (1), (2)")
		exec(cn1, "select mo_ctl('dn','flush','instant_add_pr2.base')")

		readTable := func(name string) (id uint64, extra api.SchemaExtra) {
			t.Helper()
			var data []byte
			require.NoError(t, cn1.QueryRowContext(ctx,
				"select rel_id,extra_info from mo_catalog.mo_tables where account_id=0 and reldatabase='instant_add_pr2' and relname=?",
				name).Scan(&id, &data))
			require.NoError(t, extra.Unmarshal(data))
			return id, extra
		}
		objectID := func(table string) string {
			t.Helper()
			var id string
			require.NoError(t, cn1.QueryRowContext(ctx,
				"select object_name from metadata_scan('instant_add_pr2."+table+"','a') m limit 1").Scan(&id))
			require.NotEmpty(t, id)
			return id
		}
		baseObject := objectID("base")
		baseID, _ := readTable("base")
		exec(cn1, "alter table instant_add_pr2.base add column b int, algorithm=instant")
		altered, extra := readTable("base")
		require.Equal(t, baseID, altered)
		require.Equal(t, baseObject, objectID("base"))
		require.True(t, features.IsSchemaEvolved(extra.FeatureFlag))
		require.Equal(t, uint32(2), extra.NextColSeqnum)
		exec(cn1, "create snapshot instant_add_snapshot for table instant_add_pr2 base")
		exec(cn1, "alter table instant_add_pr2.base add column parent_only int, algorithm=instant")
		exec(cn1, "create table instant_add_pr2.child clone instant_add_pr2.base {snapshot='instant_add_snapshot'}")
		_, extra = readTable("child")
		// Revision 6 Decision 1 (A1-Keep): evolved CLONE materializes a fresh
		// full-column object while preserving SchemaEvolved and NextColSeqnum.
		require.NotEqual(t, baseObject, objectID("child"))
		require.True(t, features.IsSchemaEvolved(extra.FeatureFlag))
		require.Equal(t, uint32(2), extra.NextColSeqnum)
		exec(cn1, "alter table instant_add_pr2.child add column child_only int, algorithm=instant")
		var total, nonNull int
		require.NoError(t, cn1.QueryRowContext(ctx, "select count(*),count(child_only) from instant_add_pr2.child").Scan(&total, &nonNull))
		require.Equal(t, 2, total)
		require.Zero(t, nonNull)

		// Seed the persisted high-water mark that would survive a dropped
		// highest-numbered column.
		cnService, err := cluster.GetCNService(0)
		require.NoError(t, err)
		serviceRuntime := moruntime.ServiceRuntime(cnService.ServiceID())
		internal, ok := serviceRuntime.GetGlobalVariables(moruntime.InternalSQLExecutor)
		require.True(t, ok)
		result, err := internal.(executor.SQLExecutor).Exec(ctx,
			"create table instant_add_pr2.gap_source (a int primary key)",
			executor.Options{}.WithAccountID(0).WithAdjustTableExtraFunc(func(extra *api.SchemaExtra) error {
				extra.NextColSeqnum = 4
				return nil
			}))
		require.NoError(t, err)
		result.Close()
		_, extra = readTable("gap_source")
		require.Equal(t, uint32(4), extra.NextColSeqnum)
		exec(cn1, "insert into instant_add_pr2.gap_source values (11)")
		exec(cn1, "create snapshot instant_gap_snapshot for table instant_add_pr2 gap_source")
		exec(cn1, "alter table instant_add_pr2.gap_source add column parent_only int, algorithm=instant")
		exec(cn1, "create table instant_add_pr2.gap_child clone instant_add_pr2.gap_source {snapshot='instant_gap_snapshot'}")
		_, extra = readTable("gap_child")
		require.Equal(t, uint32(4), extra.NextColSeqnum)
		exec(cn1, "alter table instant_add_pr2.gap_child add column child_only int, algorithm=instant")
		_, extra = readTable("gap_child")
		require.Equal(t, uint32(5), extra.NextColSeqnum)
		checkColumnSequence := func(table, column string) {
			t.Helper()
			var seq uint32
			var encoded []byte
			require.NoError(t, cn1.QueryRowContext(ctx,
				"select attr_seqnum,att_default from mo_catalog.mo_columns where att_database='instant_add_pr2' and att_relname=? and attname=?",
				table, column).Scan(&seq, &encoded))
			require.Equal(t, uint32(4), seq)
			var def plan.Default
			require.NoError(t, types.Decode(encoded, &def))
			require.True(t, def.GetNullAbility())
			require.Nil(t, def.GetExpr())
		}
		checkColumnSequence("gap_child", "child_only")
		exec(cn1, "restore table instant_add_pr2.gap_source {snapshot='instant_gap_snapshot'}")
		_, extra = readTable("gap_source")
		require.Equal(t, uint32(4), extra.NextColSeqnum)
		exec(cn1, "alter table instant_add_pr2.gap_source add column restored_only int, algorithm=instant")
		checkColumnSequence("gap_source", "restored_only")

		// Revision 6 §4 correction for PR 2b: these operations rebuild the
		// table. Check physical identity as well as the resulting values.
		checkCopy := func(name, columns, alter string) {
			t.Helper()
			table := "instant_add_pr2." + name
			exec(cn1, "create table "+table+" (id int primary key, "+columns+")")
			exec(cn1, "insert into "+table+" (id) values (1)")
			exec(cn1, "alter table "+table+" add column extra int, algorithm=instant")
			before, initial := readTable(name)
			require.True(t, features.IsSchemaEvolved(initial.FeatureFlag))
			exec(cn1, "alter table "+table+" "+alter)
			after, rebuilt := readTable(name)
			require.NotEqual(t, before, after, alter)
			require.False(t, features.IsSchemaEvolved(rebuilt.FeatureFlag), alter)
		}
		checkCopy("binary_t", "s binary(2)", "modify column s binary(4)")
		checkCopy("varbinary_t", "s varbinary(2)", "modify column s varbinary(4)")
		checkCopy("set_t", "s int", "alter column s set default 7")
		checkCopy("drop_t", "s int default 7", "alter column s drop default")
		exec(cn1, "create table instant_add_pr2.zero_t (id int primary key, s varchar(0))")
		exec(cn1, "insert into instant_add_pr2.zero_t (id) values (1)")
		exec(cn1, "alter table instant_add_pr2.zero_t add column extra int, algorithm=instant")
		zeroID, _ := readTable("zero_t")
		exec(cn1, "alter table instant_add_pr2.zero_t modify column s varchar(10), algorithm=inplace")
		afterZeroID, zeroExtra := readTable("zero_t")
		require.Equal(t, zeroID, afterZeroID)
		require.True(t, features.IsSchemaEvolved(zeroExtra.FeatureFlag))
		exec(cn1, "insert into instant_add_pr2.zero_t values (2, 'new', 42)")
		var countZero int
		require.NoError(t, cn1.QueryRowContext(ctx,
			"select count(*) from instant_add_pr2.zero_t where (id=1 and s is null and extra is null) or (id=2 and s='new' and extra=42)").Scan(&countZero))
		require.Equal(t, 2, countZero)

		// Rev 6 §5.1: ReplaceDef in-place VARCHAR/CHAR widening on an evolved table
		// must stay INPLACE and succeed across both CN and TN write-layout validation.
		exec(cn1, "create table instant_add_pr2.widen_t (id int primary key, s varchar(10), c char(10))")
		exec(cn1, "insert into instant_add_pr2.widen_t values (1, 'old', 'c1')")
		exec(cn1, "select mo_ctl('dn','flush','instant_add_pr2.widen_t')")
		widenID, _ := readTable("widen_t")
		exec(cn1, "alter table instant_add_pr2.widen_t add column extra int, algorithm=instant")
		exec(cn1, "alter table instant_add_pr2.widen_t modify column s varchar(30), modify column c char(30), algorithm=inplace")
		afterWidenID, widenExtra := readTable("widen_t")
		require.Equal(t, widenID, afterWidenID, "varlena widening must stay in-place")
		require.True(t, features.IsSchemaEvolved(widenExtra.FeatureFlag))
		exec(cn1, "insert into instant_add_pr2.widen_t values (2, '0123456789abcdefghij', 'char_wider_than_ten', 42)")
		exec(cn1, "select mo_ctl('dn','flush','instant_add_pr2.widen_t')")
		var ws, wc string
		var wextra int
		require.NoError(t, cn1.QueryRowContext(ctx,
			"select s, c, extra from instant_add_pr2.widen_t where id=2").Scan(&ws, &wc, &wextra))
		require.Equal(t, "0123456789abcdefghij", ws)
		require.Equal(t, "char_wider_than_ten", wc)
		require.Equal(t, 42, wextra)
		var oldExtra sql.NullInt64
		require.NoError(t, cn1.QueryRowContext(ctx,
			"select extra from instant_add_pr2.widen_t where id=1").Scan(&oldExtra))
		require.False(t, oldExtra.Valid)

		// Rev 6 §4 Decision 2b: existing BTREE/UNIQUE indexes permit Instant ADD,
		// post-evolution CREATE INDEX on added column, and subsequent Instant ADD.
		exec(cn1, "create table instant_add_pr2.idx_t (id int primary key, k int, u int, key idx_k(k), unique key uk_u(u))")
		exec(cn1, "insert into instant_add_pr2.idx_t values (1, 10, 100), (2, 20, null)")
		idxID, _ := readTable("idx_t")
		exec(cn1, "alter table instant_add_pr2.idx_t add column c1 int, algorithm=instant")
		afterIdxID, idxExtra := readTable("idx_t")
		require.Equal(t, idxID, afterIdxID)
		require.True(t, features.IsSchemaEvolved(idxExtra.FeatureFlag))
		exec(cn1, "create index idx_c1 on instant_add_pr2.idx_t(c1)")
		exec(cn1, "alter table instant_add_pr2.idx_t add column c2 int, algorithm=instant")
		exec(cn1, "insert into instant_add_pr2.idx_t values (3, 30, 300, 11, 22)")
		var c1Sum, c2Sum int
		require.NoError(t, cn1.QueryRowContext(ctx,
			"select count(*), coalesce(sum(c1),0), coalesce(sum(c2),0) from instant_add_pr2.idx_t").Scan(&total, &c1Sum, &c2Sum))
		require.Equal(t, 3, total)
		require.Equal(t, 11, c1Sum)
		require.Equal(t, 22, c2Sum)

		// Rev 6 §4 M2: DATA BRANCH DIFF across Instant ADD + varlena widening.
		// Mutate the widened column and the added column on SEPARATE rows, keep
		// row 3 untouched, insert row 4, update row 5 on branch_b, and delete
		// row 6 on branch_a; assert exact full-set equality on (tbl, flag, id,
		// s, extra) so every branch label, flag, old/new value, multiplicity,
		// and absence of untouched rows is verified (L03).
		exec(cn1, "create table instant_add_pr2.branch_src (id int primary key, s varchar(10))")
		exec(cn1, "insert into instant_add_pr2.branch_src values (1, 'old1'), (2, 'same2'), (3, 'stay3'), (5, 'base5'), (6, 'del6')")
		exec(cn1, "data branch create table instant_add_pr2.branch_a from instant_add_pr2.branch_src")
		exec(cn1, "data branch create table instant_add_pr2.branch_b from instant_add_pr2.branch_src")
		exec(cn1, "alter table instant_add_pr2.branch_a add column extra int, algorithm=instant")
		exec(cn1, "alter table instant_add_pr2.branch_b add column extra int, algorithm=instant")
		exec(cn1, "alter table instant_add_pr2.branch_a modify column s varchar(30), algorithm=inplace")
		exec(cn1, "alter table instant_add_pr2.branch_b modify column s varchar(30), algorithm=inplace")
		// Row 1: ONLY widened VARCHAR column changes on branch_a; added column remains NULL.
		exec(cn1, "update instant_add_pr2.branch_a set s='widened_only_row_1' where id=1")
		// Row 2: ONLY Instant-added column changes on branch_a; VARCHAR stays identical.
		exec(cn1, "update instant_add_pr2.branch_a set extra=99 where id=2")
		// Row 3: untouched on both branches (must NOT appear in diff).
		// Row 4: new insert on branch_a carrying widened string and non-NULL added value.
		exec(cn1, "insert into instant_add_pr2.branch_a values (4, 'inserted_wide_4', 77)")
		// Row 5: updated on branch_b (widened string + added value).
		exec(cn1, "update instant_add_pr2.branch_b set s='base_wide_row_5', extra=55 where id=5")
		// Row 6: deleted on branch_a (verifies old value + synthetic NULL on DELETE).
		exec(cn1, "delete from instant_add_pr2.branch_a where id=6")
		type branchDiffRow struct {
			tbl   string
			flag  string
			id    int
			s     sql.NullString
			extra sql.NullInt64
		}
		queryBranchDiff := func(stmt string) []branchDiffRow {
			t.Helper()
			rows, qErr := cn1.QueryContext(ctx, stmt)
			require.NoError(t, qErr)
			defer func() { require.NoError(t, rows.Close()) }()
			var out []branchDiffRow
			for rows.Next() {
				var r branchDiffRow
				require.NoError(t, rows.Scan(&r.tbl, &r.flag, &r.id, &r.s, &r.extra))
				out = append(out, r)
			}
			require.NoError(t, rows.Err())
			return out
		}
		wantDiff := []branchDiffRow{
			{tbl: "branch_a", flag: "UPDATE", id: 1, s: sql.NullString{String: "widened_only_row_1", Valid: true}, extra: sql.NullInt64{Valid: false}},
			{tbl: "branch_a", flag: "UPDATE", id: 2, s: sql.NullString{String: "same2", Valid: true}, extra: sql.NullInt64{Int64: 99, Valid: true}},
			{tbl: "branch_a", flag: "INSERT", id: 4, s: sql.NullString{String: "inserted_wide_4", Valid: true}, extra: sql.NullInt64{Int64: 77, Valid: true}},
			{tbl: "branch_b", flag: "UPDATE", id: 5, s: sql.NullString{String: "base_wide_row_5", Valid: true}, extra: sql.NullInt64{Int64: 55, Valid: true}},
			{tbl: "branch_a", flag: "DELETE", id: 6, s: sql.NullString{String: "del6", Valid: true}, extra: sql.NullInt64{Valid: false}},
		}
		gotDiff := queryBranchDiff("data branch diff instant_add_pr2.branch_a against instant_add_pr2.branch_b")
		require.ElementsMatch(t, wantDiff, gotDiff, "DATA BRANCH DIFF must match exact expected rows, flags, branch labels, and multiplicities")

		// Deterministically force VisibleStateChangesHandle recovery on evolved +
		// widened branch_a and verify the recovered diff matches wantDiff identically (Round 3 L01).
		func() {
			if fault.Enable() {
				defer fault.Disable()
			}
			const forcePoint = "visible_state_force_recovery"
			const enteredPoint = "visible_state_recovery_entered:branch_a"
			const countPoint = "visible_state_recovery_entered:branch_a:count"
			require.NoError(t, fault.AddFaultPoint(ctx, forcePoint, ":::", "echo", 0, "branch_a", false))
			defer func() { _, _ = fault.RemoveFaultPoint(context.Background(), forcePoint) }()
			require.NoError(t, fault.AddFaultPoint(ctx, enteredPoint, ":::", "echo", 0, "", false))
			defer func() { _, _ = fault.RemoveFaultPoint(context.Background(), enteredPoint) }()
			require.NoError(t, fault.AddFaultPoint(ctx, countPoint, ":::", "getcount", 0, enteredPoint, false))
			defer func() { _, _ = fault.RemoveFaultPoint(context.Background(), countPoint) }()

			recoveredDiff := queryBranchDiff("data branch diff instant_add_pr2.branch_a against instant_add_pr2.branch_b")
			cnt, _, ok := fault.TriggerFault(countPoint)
			require.True(t, ok, "expected visible_state_recovery_entered count observer")
			require.GreaterOrEqual(t, cnt, int64(1), "DATA BRANCH DIFF must actually enter NewVisibleStateChangesHandle recovery")
			require.ElementsMatch(t, wantDiff, recoveredDiff, "VisibleStateChangesHandle recovered diff must match exact expected result set")
		}()

		// Multi-generation branch with identity column layout ([0,1,2]) where
		// ONLY VARCHAR width widened (10 -> 30) between historical ancestor
		// segment and current branch segment (Round 3 M01): both segments write
		// into the same branch hashmap, so historical width metadata must be
		// normalized even without layout projection or endpoint hydration.
		exec(cn1, "create table instant_add_pr2.widen_src (id int primary key, s varchar(10))")
		exec(cn1, "alter table instant_add_pr2.widen_src add column extra int, algorithm=instant")
		exec(cn1, "insert into instant_add_pr2.widen_src values (1, 'init1', 10), (2, 'del2', 20)")
		exec(cn1, "data branch create table instant_add_pr2.widen_b from instant_add_pr2.widen_src")
		// Historical segment writes on widen_src (at VARCHAR(10)) between widen_b and widen_a.
		exec(cn1, "insert into instant_add_pr2.widen_src values (3, 'hist3', 30)")
		exec(cn1, "delete from instant_add_pr2.widen_src where id=2")
		exec(cn1, "data branch create table instant_add_pr2.widen_a from instant_add_pr2.widen_src")
		// Both sibling branches widen s in-place to VARCHAR(30) while keeping identical [id, s, extra] layout.
		exec(cn1, "alter table instant_add_pr2.widen_a modify column s varchar(30), algorithm=inplace")
		exec(cn1, "alter table instant_add_pr2.widen_b modify column s varchar(30), algorithm=inplace")
		// Current segment write on widen_a (at VARCHAR(30)).
		exec(cn1, "insert into instant_add_pr2.widen_a values (4, 'wide_current_segment_val', 40)")
		gotWidenDiff := queryBranchDiff("data branch diff instant_add_pr2.widen_a against instant_add_pr2.widen_b")
		wantWidenDiff := []branchDiffRow{
			{tbl: "widen_a", flag: "DELETE", id: 2, s: sql.NullString{String: "del2", Valid: true}, extra: sql.NullInt64{Int64: 20, Valid: true}},
			{tbl: "widen_a", flag: "INSERT", id: 3, s: sql.NullString{String: "hist3", Valid: true}, extra: sql.NullInt64{Int64: 30, Valid: true}},
			{tbl: "widen_a", flag: "INSERT", id: 4, s: sql.NullString{String: "wide_current_segment_val", Valid: true}, extra: sql.NullInt64{Int64: 40, Valid: true}},
		}
		require.ElementsMatch(t, wantWidenDiff, gotWidenDiff, "multi-generation identity-layout widening diff must normalize historical segment width")

		// Multi-generation VARCHAR PRIMARY KEY widening across both an ancestor
		// DELETE and a current-branch pre-widening DELETE (Round 4 M01): both
		// tombstones enter the same tombstone hashmap, so pre-widening current-
		// segment tombstone PKs must also be normalized to VARCHAR(30).
		exec(cn1, "create table instant_add_pr2.widen_pk_src (id varchar(10) primary key, s varchar(10))")
		exec(cn1, "alter table instant_add_pr2.widen_pk_src add column extra int, algorithm=instant")
		exec(cn1, "insert into instant_add_pr2.widen_pk_src values ('k1', 'v1', 10), ('k2', 'v2', 20), ('k3', 'stay', 30)")
		exec(cn1, "data branch create table instant_add_pr2.widen_pk_b from instant_add_pr2.widen_pk_src")
		// Ancestor delete (historical segment) while PK is VARCHAR(10).
		exec(cn1, "delete from instant_add_pr2.widen_pk_src where id='k1'")
		exec(cn1, "data branch create table instant_add_pr2.widen_pk_a from instant_add_pr2.widen_pk_src")
		// Current-branch delete BEFORE widening (current segment logtail retains VARCHAR(10) PK).
		exec(cn1, "delete from instant_add_pr2.widen_pk_a where id='k2'")
		widenPKABefore, _ := readTable("widen_pk_a")
		widenPKBBefore, _ := readTable("widen_pk_b")
		exec(cn1, "alter table instant_add_pr2.widen_pk_a modify column id varchar(30) not null, algorithm=inplace")
		exec(cn1, "alter table instant_add_pr2.widen_pk_b modify column id varchar(30) not null, algorithm=inplace")
		widenPKAAfter, _ := readTable("widen_pk_a")
		widenPKBAfter, _ := readTable("widen_pk_b")
		require.Equal(t, widenPKABefore, widenPKAAfter, "VARCHAR PK widening must stay INPLACE")
		require.Equal(t, widenPKBBefore, widenPKBAfter, "VARCHAR PK widening must stay INPLACE")
		type strPKDiffRow struct {
			tbl   string
			flag  string
			id    string
			s     sql.NullString
			extra sql.NullInt64
		}
		var gotPKDiff []strPKDiffRow
		func() {
			pkDiffRows, err := cn1.QueryContext(ctx, "data branch diff instant_add_pr2.widen_pk_a against instant_add_pr2.widen_pk_b")
			require.NoError(t, err)
			defer func() { require.NoError(t, pkDiffRows.Close()) }()
			for pkDiffRows.Next() {
				var r strPKDiffRow
				require.NoError(t, pkDiffRows.Scan(&r.tbl, &r.flag, &r.id, &r.s, &r.extra))
				gotPKDiff = append(gotPKDiff, r)
			}
			require.NoError(t, pkDiffRows.Err())
		}()
		wantPKDiff := []strPKDiffRow{
			{tbl: "widen_pk_a", flag: "DELETE", id: "k1", s: sql.NullString{String: "v1", Valid: true}, extra: sql.NullInt64{Int64: 10, Valid: true}},
			{tbl: "widen_pk_a", flag: "DELETE", id: "k2", s: sql.NullString{String: "v2", Valid: true}, extra: sql.NullInt64{Int64: 20, Valid: true}},
		}
		require.ElementsMatch(t, wantPKDiff, gotPKDiff, "VARCHAR PK widening must normalize both ancestor and current pre-widening tombstones")

		// Round 5 M01: DATA BRANCH MERGE with >8192 source changes on a widened
		// VARCHAR(10)->VARCHAR(30) PRIMARY KEY forcing destination
		// VisibleStateChangesHandle recovery (selectRows pushdown on pre-widening
		// beforeScan VARCHAR(10) PK vector).
		exec(cn1, "create table instant_add_pr2.merge_pk_src (id varchar(10) primary key, v int)")
		exec(cn1, "insert into instant_add_pr2.merge_pk_src values ('k0', 1), ('k1', 2), ('k2', 3)")
		exec(cn1, "data branch create table instant_add_pr2.merge_pk_dst from instant_add_pr2.merge_pk_src")
		exec(cn1, "data branch create table instant_add_pr2.merge_pk_src_b from instant_add_pr2.merge_pk_src")
		exec(cn1, "alter table instant_add_pr2.merge_pk_dst add column extra int, algorithm=instant")
		exec(cn1, "alter table instant_add_pr2.merge_pk_src_b add column extra int, algorithm=instant")
		exec(cn1, "alter table instant_add_pr2.merge_pk_dst modify column id varchar(30) not null, algorithm=inplace")
		exec(cn1, "alter table instant_add_pr2.merge_pk_src_b modify column id varchar(30) not null, algorithm=inplace")
		// >8192 source changes so LoadKeys returns nil and VisibleStateChangesHandle installs selectRows.
		exec(cn1, "update instant_add_pr2.merge_pk_src_b set v=20, extra=200 where id='k1'")
		exec(cn1, "insert into instant_add_pr2.merge_pk_src_b select concat('wide_row_', lpad(result, 6, '0')), result, result*10 from generate_series(1, 8200) g")
		exec(cn1, "update instant_add_pr2.merge_pk_dst set v=30 where id='k2'")
		func() {
			if fault.Enable() {
				defer fault.Disable()
			}
			const forcePoint = "visible_state_force_recovery"
			const enteredPoint = "visible_state_recovery_entered:merge_pk_dst"
			const countPoint = "visible_state_recovery_entered:merge_pk_dst:count"
			require.NoError(t, fault.AddFaultPoint(ctx, forcePoint, ":::", "echo", 0, "merge_pk_dst", false))
			defer func() { _, _ = fault.RemoveFaultPoint(context.Background(), forcePoint) }()
			require.NoError(t, fault.AddFaultPoint(ctx, enteredPoint, ":::", "echo", 0, "", false))
			defer func() { _, _ = fault.RemoveFaultPoint(context.Background(), enteredPoint) }()
			require.NoError(t, fault.AddFaultPoint(ctx, countPoint, ":::", "getcount", 0, enteredPoint, false))
			defer func() { _, _ = fault.RemoveFaultPoint(context.Background(), countPoint) }()

			exec(cn1, "data branch merge instant_add_pr2.merge_pk_src_b into instant_add_pr2.merge_pk_dst")
			cnt, _, ok := fault.TriggerFault(countPoint)
			require.True(t, ok, "expected visible_state_recovery_entered count observer for merge_pk_dst")
			require.GreaterOrEqual(t, cnt, int64(1), "DATA BRANCH MERGE must enter VisibleStateChangesHandle recovery on destination")
		}()
		var mergeTotal, k1V, k2V int
		var k0Extra, k1Extra sql.NullInt64
		require.NoError(t, cn1.QueryRowContext(ctx, "select count(*) from instant_add_pr2.merge_pk_dst").Scan(&mergeTotal))
		require.Equal(t, 8203, mergeTotal)
		require.NoError(t, cn1.QueryRowContext(ctx, "select extra from instant_add_pr2.merge_pk_dst where id='k0'").Scan(&k0Extra))
		require.False(t, k0Extra.Valid)
		require.NoError(t, cn1.QueryRowContext(ctx, "select v, extra from instant_add_pr2.merge_pk_dst where id='k1'").Scan(&k1V, &k1Extra))
		require.Equal(t, 20, k1V)
		require.True(t, k1Extra.Valid)
		require.EqualValues(t, 200, k1Extra.Int64)
		require.NoError(t, cn1.QueryRowContext(ctx, "select v from instant_add_pr2.merge_pk_dst where id='k2'").Scan(&k2V))
		require.Equal(t, 30, k2V)

		// Evolved table RENAME + subsequent Instant ADD preserves evolution state.
		exec(cn1, "create table instant_add_pr2.ren_src (id int primary key)")
		exec(cn1, "insert into instant_add_pr2.ren_src values (1)")
		exec(cn1, "alter table instant_add_pr2.ren_src add column c1 int, algorithm=instant")
		exec(cn1, "rename table instant_add_pr2.ren_src to instant_add_pr2.ren_dst")
		exec(cn1, "alter table instant_add_pr2.ren_dst add column c2 int, algorithm=instant")
		exec(cn1, "insert into instant_add_pr2.ren_dst values (2, 10, 20)")
		var renC1, renC2 int
		require.NoError(t, cn1.QueryRowContext(ctx,
			"select count(*), count(c1), count(c2) from instant_add_pr2.ren_dst").Scan(&total, &renC1, &renC2))
		require.Equal(t, 2, total)
		require.Equal(t, 1, renC1)
		require.Equal(t, 1, renC2)

		cn2 := open(1)
		checkCached := func() {
			var enabled int
			require.NoError(t, cn2.QueryRowContext(ctx, "select @@global.enable_instant_add_column").Scan(&enabled))
			require.Equal(t, 1, enabled)
		}
		checkCached()
		_, err = cn2.ExecContext(ctx, "set session enable_instant_add_column=1")
		require.Error(t, err)

		// Rev 6 §5.2: Fake-PK table (no explicit PK) supports Instant ADD
		// concurrently with writers on another CN and preserves historical NULLs.
		exec(cn1, "create table instant_add_pr2.fakepk_t (a int)")
		exec(cn1, "insert into instant_add_pr2.fakepk_t values (10)")
		fkID, _ := readTable("fakepk_t")
		require.NoError(t, pauseInstantAdd(t, ctx, cluster, cn2, "fakepk_t",
			"alter table instant_add_pr2.fakepk_t add column b int, algorithm=instant", func() {
				exec(cn1, "insert into instant_add_pr2.fakepk_t values (20)")
			}))
		fkAfterID, fkExtra := readTable("fakepk_t")
		require.Equal(t, fkID, fkAfterID)
		require.True(t, features.IsSchemaEvolved(fkExtra.FeatureFlag))
		exec(cn1, "insert into instant_add_pr2.fakepk_t values (30, 300)")
		var fkNonNull int
		require.NoError(t, cn1.QueryRowContext(ctx,
			"select count(*), count(b) from instant_add_pr2.fakepk_t").Scan(&total, &fkNonNull))
		require.Equal(t, 3, total)
		require.Equal(t, 1, fkNonNull)

		// Rev 6 §5.2 & M01/L02: Real live uncommitted Optimistic RC INSERT
		// (in-memory Fake-PK, S3 object-writer, and Instant ADD + RENAME) held
		// open on cn2 while cn1 commits Instant ADD; advancing SnapshotTS and
		// direct COMMIT must both fail with retryable ErrTxnNeedRetryWithDefChanged
		// rather than ErrInvalidInput or ErrNoSuchTable.
		func() {
			cn2Svc, err := cluster.GetCNService(1)
			require.NoError(t, err)
			restoreOpt := setIssue27718TxnConfig([]embed.ServiceOperator{cn2Svc}, pbtxn.TxnMode_Optimistic, pbtxn.TxnIsolation_RC)
			defer restoreOpt()
			optConn := open(1)

			// CN2 needs the CREATE before BEGIN and the final ALTER or RENAME
			// before advancing the same transaction's RC snapshot.
			beginWrite := func(stmt string) {
				t.Helper()
				waitForAuthCatalogReplay(t, ctx, cluster)
				exec(optConn, "begin")
				exec(optConn, stmt)
			}
			requireStaleWriteRejected := func(table string) {
				t.Helper()
				waitForAuthCatalogReplay(t, ctx, cluster)
				query := "select count(*) from instant_add_pr2." + table
				_, err := optConn.ExecContext(ctx, query)
				require.ErrorContains(t, err, "txn need retry in rc mode, def changed")
				_, err = optConn.ExecContext(ctx, "commit")
				require.ErrorContains(t, err, "txn need retry in rc mode, def changed")
				_, _ = optConn.ExecContext(ctx, "rollback")
				var rows int
				require.NoError(t, cn1.QueryRowContext(ctx, query).Scan(&rows))
				require.Zero(t, rows, "stale write to %s must not be committed", table)
			}

			// 1) In-memory uncommitted Fake-PK INSERT across Instant ADD.
			exec(cn1, "create table instant_add_pr2.opt_rc_mem (a int, payload varchar(64))")
			beginWrite("insert into instant_add_pr2.opt_rc_mem values (1, 'stale_mem')")
			exec(cn1, "alter table instant_add_pr2.opt_rc_mem add column extra int, algorithm=instant")
			requireStaleWriteRejected("opt_rc_mem")
			exec(cn1, "insert into instant_add_pr2.opt_rc_mem values (2, 'fresh_mem', 42)")
			var memExtra int
			require.NoError(t, cn1.QueryRowContext(ctx, "select count(*), count(extra) from instant_add_pr2.opt_rc_mem").Scan(&total, &memExtra))
			require.Equal(t, 1, total)
			require.Equal(t, 1, memExtra)

			// 2) Spilled / CN S3-object uncommitted INSERT across Instant ADD (>1 MiB LOAD DATA).
			exec(cn1, "create table instant_add_pr2.opt_rc_s3 (a int primary key, payload varchar(2048))")
			var spillCSV strings.Builder
			spillPad := strings.Repeat("s", 2048)
			for key := 1; key <= 600; key++ {
				fmt.Fprintf(&spillCSV, "%d,%s\\n", key, spillPad)
			}
			beginWrite("load data inline format='csv', data='" + spillCSV.String() +
				"' into table instant_add_pr2.opt_rc_s3 fields terminated by ',' (a,payload)")
			exec(cn1, "alter table instant_add_pr2.opt_rc_s3 add column extra int, algorithm=instant")
			requireStaleWriteRejected("opt_rc_s3")
			exec(cn1, "insert into instant_add_pr2.opt_rc_s3 values (999, 'fresh_s3', 88)")
			require.NoError(t, cn1.QueryRowContext(ctx, "select count(*), count(extra) from instant_add_pr2.opt_rc_s3").Scan(&total, &memExtra))
			require.Equal(t, 1, total)
			require.Equal(t, 1, memExtra)

			// 3) Uncommitted INSERT across Instant ADD + RENAME TABLE -> failed
			// advance -> statement rollback -> direct COMMIT (live M01 check).
			exec(cn1, "create table instant_add_pr2.opt_rc_ren (a int primary key, payload varchar(64))")
			beginWrite("insert into instant_add_pr2.opt_rc_ren values (1, 'stale_ren')")
			exec(cn1, "alter table instant_add_pr2.opt_rc_ren add column extra int, algorithm=instant")
			exec(cn1, "rename table instant_add_pr2.opt_rc_ren to instant_add_pr2.opt_rc_ren_after")
			requireStaleWriteRejected("opt_rc_ren_after")
			exec(cn1, "insert into instant_add_pr2.opt_rc_ren_after values (2, 'fresh_ren', 77)")
			require.NoError(t, cn1.QueryRowContext(ctx, "select count(*), count(extra) from instant_add_pr2.opt_rc_ren_after").Scan(&total, &memExtra))
			require.Equal(t, 1, total)
			require.Equal(t, 1, memExtra)
		}()

		// Two-CN kill-switch linearization (explicit fails; implicit rolls back
		// T1 cleanly releasing A-X and restarts T2 COPY).
		for _, tc := range []struct {
			name, suffix string
		}{
			{"explicit_add", ", algorithm=instant"},
			{"implicit_add", ""},
		} {
			exec(cn1, "set global enable_instant_add_column=1")
			exec(cn1, "create table instant_add_pr2."+tc.name+" (a int primary key)")
			exec(cn1, "insert into instant_add_pr2."+tc.name+" values (10)")
			originalID, _ := readTable(tc.name)
			err := pauseInstantAdd(t, ctx, cluster, cn2, tc.name, "alter table instant_add_pr2."+tc.name+" add column b int"+tc.suffix, func() {
				exec(cn1, "set global enable_instant_add_column=0")
			})
			currentID, extra := readTable(tc.name)
			require.False(t, features.IsSchemaEvolved(extra.FeatureFlag))
			if tc.suffix != "" {
				require.ErrorContains(t, err, "disabled by enable_instant_add_column")
				require.Equal(t, originalID, currentID)
			} else {
				require.NoError(t, err)
				require.NotEqual(t, originalID, currentID, "COPY T2 must replace the physical table")
				require.Equal(t, uint32(2), extra.NextColSeqnum)
			}
		}

		exec(cn1, "set global enable_instant_add_column=1")
		exec(cn1, "create table instant_add_pr2.writes (a int primary key, payload varchar(2048))")
		exec(cn1, "insert into instant_add_pr2.writes values (1,'remove')")
		require.NoError(t, pauseInstantAdd(t, ctx, cluster, cn2, "writes",
			"alter table instant_add_pr2.writes add b int, algorithm=instant", func() {
				exec(cn1, "insert into instant_add_pr2.writes values (2,'small')")
				exec(cn1, "update instant_add_pr2.writes set payload='updated' where a=2")
				exec(cn1, "delete from instant_add_pr2.writes where a=1")
			}))

		// More than 1 MiB of inline data takes the CN object-write path.
		const importedRows = 600
		var data strings.Builder
		payload := strings.Repeat("x", 2048)
		for key := 100; key < 100+importedRows; key++ {
			fmt.Fprintf(&data, "%d,%s\\n", key, payload)
		}
		require.NoError(t, pauseInstantAdd(t, ctx, cluster, cn2, "writes",
			"alter table instant_add_pr2.writes add c int, algorithm=instant", func() {
				result, err := cn1.ExecContext(ctx, "load data inline format='csv', data='"+data.String()+
					"' into table instant_add_pr2.writes fields terminated by ',' (a,payload)")
				require.NoError(t, err, "load data through the CN object writer")
				rows, err := result.RowsAffected()
				require.NoError(t, err)
				require.Equal(t, int64(importedRows), rows)
				var objectRows int
				require.NoError(t, cn1.QueryRowContext(ctx,
					"select coalesce(sum(m.rows_cnt),0) from metadata_scan('instant_add_pr2.writes','a') m").Scan(&objectRows))
				require.GreaterOrEqual(t, objectRows, importedRows)
			}))
		exec(cn1, "insert into instant_add_pr2.writes values (3,'new',33,44)")
		var keySum, allocatedB, allocatedC int
		require.NoError(t, cn1.QueryRowContext(ctx,
			"select count(*),sum(a),sum(b),sum(c) from instant_add_pr2.writes").Scan(&total, &keySum, &allocatedB, &allocatedC))
		require.Equal(t, importedRows+2, total)
		require.Equal(t, (100+699)*importedRows/2+2+3, keySum)
		require.Equal(t, 33, allocatedB)
		require.Equal(t, 44, allocatedC)
		require.NoError(t, cn1.QueryRowContext(ctx,
			"select count(*) from instant_add_pr2.writes where a between 100 and 699 and length(payload)=2048 and b is null and c is null").Scan(&total))
		require.Equal(t, importedRows, total)
		var updated string
		require.NoError(t, cn1.QueryRowContext(ctx, "select payload from instant_add_pr2.writes where a=2").Scan(&updated))
		require.Equal(t, "updated", updated)

		exec(cn1, "set session transaction_isolation='REPEATABLE-READ'")
		exec(cn1, "create table instant_add_pr2.si_add (a int primary key)")
		exec(cn1, "insert into instant_add_pr2.si_add values (17)")
		siID, _ := readTable("si_add")
		_, err = cn1.ExecContext(ctx, "alter table instant_add_pr2.si_add add b int, algorithm=instant")
		require.ErrorContains(t, err, "requires an autocommit pessimistic RC transaction")
		rejectedID, _ := readTable("si_add")
		require.Equal(t, siID, rejectedID)
		exec(cn1, "alter table instant_add_pr2.si_add add b int")
		copiedID, siExtra := readTable("si_add")
		require.NotEqual(t, siID, copiedID)
		require.False(t, features.IsSchemaEvolved(siExtra.FeatureFlag))
		var siKey int
		require.NoError(t, cn1.QueryRowContext(ctx,
			"select a, count(b) from instant_add_pr2.si_add group by a").Scan(&siKey, &nonNull))
		require.Equal(t, 17, siKey)
		require.Zero(t, nonNull)
		exec(cn1, "set session transaction_isolation='READ-COMMITTED'")

		// Publication & published-view & implicit COPY fallback under concurrent publication.
		exec(cn1, "create account instant_add_subscriber admin_name 'admin' identified by '111'")
		exec(cn1, "create publication instant_add_pub database instant_add_pr2 table explicit_add account instant_add_subscriber")
		err = pauseInstantAdd(t, ctx, cluster, cn2, "implicit_add", "alter table instant_add_pr2.implicit_add add column c int, algorithm=instant", func() {
			exec(cn1, "alter publication instant_add_pub table explicit_add,implicit_add")
		})
		require.ErrorContains(t, err, "ALGORITHM=INSTANT is not supported")
		_, err = cn2.ExecContext(ctx, "alter table instant_add_pr2.implicit_add add column c int, algorithm=instant")
		require.ErrorContains(t, err, "covered by CDC or a publication")
		_, extra = readTable("implicit_add")
		require.False(t, features.IsSchemaEvolved(extra.FeatureFlag))

		// Implicit ADD COLUMN racing with concurrent publication must roll back T1
		// cleanly (releasing A-X) and succeed via clean T2 COPY.
		exec(cn1, "create table instant_add_pr2.pub_fallback (a int primary key)")
		exec(cn1, "insert into instant_add_pr2.pub_fallback values (5)")
		pubFbID, _ := readTable("pub_fallback")
		require.NoError(t, pauseInstantAdd(t, ctx, cluster, cn2, "pub_fallback", "alter table instant_add_pr2.pub_fallback add column b int", func() {
			exec(cn1, "alter publication instant_add_pub table explicit_add,implicit_add,pub_fallback")
		}))
		pubFbAfterID, pubFbExtra := readTable("pub_fallback")
		require.NotEqual(t, pubFbID, pubFbAfterID, "implicit Instant ADD must fall back to clean T2 COPY on concurrent publication")
		require.False(t, features.IsSchemaEvolved(pubFbExtra.FeatureFlag))

		// Published view database symmetric guard: publishing a view blocks
		// Instant ADD on same-DB private base tables.
		exec(cn1, "create database instant_add_view_db")
		exec(cn1, "use instant_add_view_db")
		exec(cn1, "create table private_base (a int primary key)")
		exec(cn1, "create view pub_v as select a from private_base")
		exec(cn1, "use instant_add_pr2")
		exec(cn1, "create publication instant_add_view_pub database instant_add_view_db table pub_v account instant_add_subscriber")
		waitForAuthCatalogReplay(t, ctx, cluster)
		_, err = cn2.ExecContext(ctx, "alter table instant_add_view_db.private_base add column b int, algorithm=instant")
		require.ErrorContains(t, err, "ALGORITHM=INSTANT is not supported")

		_, err = cn1.ExecContext(ctx, "alter publication instant_add_pub table base")
		require.ErrorContains(t, err, "publication cannot cover schema-evolved table")
		var published string
		require.NoError(t, cn1.QueryRowContext(ctx, "select table_list from mo_catalog.mo_pubs where pub_name='instant_add_pub'").Scan(&published))
		require.Equal(t, "explicit_add,implicit_add,pub_fallback", published)
		_, err = cn1.ExecContext(ctx, "create publication instant_add_pub_all database * account instant_add_subscriber")
		require.ErrorContains(t, err, "publication cannot cover schema-evolved table")
		exec(cn1, "create database instant_add_pr2_target")
		exec(cn1, "create table instant_add_pr2_target.explicit_add (a int primary key)")
		exec(cn1, "create table instant_add_pr2_target.implicit_add (a int primary key)")
		exec(cn1, "create table instant_add_pr2_target.pub_fallback (a int primary key)")
		exec(cn1, "alter table instant_add_pr2_target.explicit_add add b int, algorithm=instant")
		_, err = cn1.ExecContext(ctx, "alter publication instant_add_pub database instant_add_pr2_target")
		require.ErrorContains(t, err, "publication cannot cover schema-evolved table")
		var publicationDB string
		require.NoError(t, cn1.QueryRowContext(ctx,
			"select database_name,table_list from mo_catalog.mo_pubs where pub_name='instant_add_pub'").Scan(&publicationDB, &published))
		require.Equal(t, "instant_add_pr2", publicationDB)
		require.Equal(t, "explicit_add,implicit_add,pub_fallback", published)

		// CDC concurrent admission serialized on mo_tables('mo_pubs') A-X <-> A-S.
		if waiter, ok := any(cluster).(interface {
			WaitCNStoreTaskServiceCreatedIndexed(context.Context, int)
		}); ok {
			waiter.WaitCNStoreTaskServiceCreatedIndexed(ctx, 0)
		}
		exec(cn1, "create pitr instant_add_cdc_pitr for database instant_add_pr2 range 3 'h'")
		exec(cn1, "create table instant_add_pr2.cdc_source (a int primary key)")
		exec(cn1, "create table instant_add_pr2.cdc_sink (a int primary key)")
		uri := fmt.Sprintf("mysql://dump:111@127.0.0.1:%d", cnService.GetServiceConfig().CN.Frontend.Port)
		createTask := func(task, source string) string {
			return fmt.Sprintf("create cdc %s '%s' 'matrixone' '%s' 'instant_add_pr2.%s:instant_add_pr2.cdc_sink' {'Level'='table','NoFull'='true'}",
				task, uri, uri, source)
		}
		err = pauseInstantAdd(t, ctx, cluster, cn2, "cdc_source", "alter table instant_add_pr2.cdc_source add column b int, algorithm=instant", func() {
			_, taskErr := cn1.ExecContext(ctx, createTask("instant_add_cdc", "cdc_source"))
			require.NoError(t, taskErr, "start fixture CDC task")
		})
		require.ErrorContains(t, err, "ALGORITHM=INSTANT is not supported")
		_, err = cn2.ExecContext(ctx, "alter table instant_add_pr2.cdc_source add column b int, algorithm=instant")
		require.ErrorContains(t, err, "covered by CDC or a publication")
		_, extra = readTable("cdc_source")
		require.False(t, features.IsSchemaEvolved(extra.FeatureFlag))
		_, err = cn1.ExecContext(ctx, createTask("instant_add_rejected_cdc", "base"))
		require.ErrorContains(t, err, "CDC does not support schema-evolved source table")
		exec(cn1, "create table instant_add_pr2.cdc_wait_source (a int primary key)")
		waitingCDC := make(chan error, 1)
		require.NoError(t, pauseInstantAddAt(t, ctx, cluster, cn2, "instant-add-after-admission-lock:cdc_wait_source",
			"alter table instant_add_pr2.cdc_wait_source add b int, algorithm=instant", func() {
				go func() {
					_, err := cn1.ExecContext(ctx, createTask("instant_add_waiting_cdc", "cdc_wait_source"))
					waitingCDC <- err
				}()
				require.Eventually(t, func() bool {
					return catalogRowHasWaiter(cluster, catalog.MO_TABLES_ID, catalog.MO_PUBS)
				}, 20*time.Second, 10*time.Millisecond, "CDC task transaction must wait on the shared mo_pubs admission lock")
			}))
		select {
		case err = <-waitingCDC:
			require.ErrorContains(t, err, "CDC does not support schema-evolved source table instant_add_pr2.cdc_wait_source")
		case <-ctx.Done():
			t.Fatal("CDC task creation did not finish after ADD committed")
		}
		_, extra = readTable("cdc_wait_source")
		require.True(t, features.IsSchemaEvolved(extra.FeatureFlag))
		var tasks int
		require.NoError(t, cn1.QueryRowContext(ctx,
			"select count(*) from mo_catalog.mo_cdc_task where task_name in ('instant_add_cdc','instant_add_rejected_cdc','instant_add_waiting_cdc')").Scan(&tasks))
		require.Equal(t, 1, tasks)

		var tableName, ddl string
		require.NoError(t, cn1.QueryRowContext(ctx, "show create table instant_add_pr2.base").Scan(&tableName, &ddl))
		require.Contains(t, strings.ToLower(ddl), "b` int")
		exec(cn1, "alter table instant_add_pr2.base alter column b set default 99")
		exec(cn1, "insert into instant_add_pr2.base(a) values (3)")
		var key, value int
		require.NoError(t, cn1.QueryRowContext(ctx,
			"select a from instant_add_pr2.base where b is null order by b,a limit 1").Scan(&key))
		require.Equal(t, 1, key)
		require.NoError(t, cn1.QueryRowContext(ctx,
			"select a,b from instant_add_pr2.base where b is not null order by b limit 1").Scan(&key, &value))
		require.Equal(t, 3, key)
		require.Equal(t, 99, value)
		require.NoError(t, cn1.QueryRowContext(ctx, "select count(*),count(b) from instant_add_pr2.base").Scan(&total, &nonNull))
		require.Equal(t, 3, total)
		require.Equal(t, 1, nonNull)

		for _, finish := range []string{"commit", "rollback"} {
			table := "explicit_txn_" + finish
			qualified := "instant_add_pr2." + table
			exec(cn1, "create table "+qualified+"(a int primary key)")
			originalID, _ := readTable(table)
			exec(cn1, "begin")
			exec(cn1, "insert into "+qualified+" values (1)")
			_, err := cn1.ExecContext(ctx, "alter table "+qualified+" add b int, algorithm=instant")
			require.ErrorContains(t, err, "requires an autocommit pessimistic RC transaction")
			exec(cn1, "alter table "+qualified+" add b int")
			copiedID, extra := readTable(table)
			require.NotEqual(t, originalID, copiedID)
			require.False(t, features.IsSchemaEvolved(extra.FeatureFlag))
			exec(cn1, finish)
			resultID, _ := readTable(table)
			if finish == "commit" {
				require.Equal(t, copiedID, resultID)
				require.NoError(t, cn1.QueryRowContext(ctx, "select count(*),count(b) from "+qualified).Scan(&total, &nonNull))
				require.Equal(t, 1, total)
				require.Zero(t, nonNull)
			} else {
				require.Equal(t, originalID, resultID)
				require.NoError(t, cn1.QueryRowContext(ctx, "select count(*) from "+qualified).Scan(&total))
				require.Zero(t, total)
				_, err := cn1.ExecContext(ctx, "select b from "+qualified)
				require.Error(t, err, "rolled-back COPY must leave the old schema")
			}
		}
	})
}

func pauseInstantAdd(t *testing.T, ctx context.Context, cluster embed.Cluster, conn *sql.Conn, name, stmt string, whilePaused func()) error {
	t.Helper()
	return pauseInstantAddAt(t, ctx, cluster, conn, "instant-add-after-plan:"+name, stmt, whilePaused)
}

func pauseInstantAddAt(t *testing.T, ctx context.Context, cluster embed.Cluster, conn *sql.Conn, point, stmt string, whilePaused func()) error {
	t.Helper()
	// The ADD runs on a different CN from setup and verification. Order
	// those handoffs without serializing the work inside the pause.
	waitForAuthCatalogReplay(t, ctx, cluster)
	if fault.Enable() {
		defer fault.Disable()
	}
	waiters := point + ":waiters"
	require.NoError(t, fault.AddFaultPoint(ctx, point, "1:1::", "wait", 0, "", false))
	defer func() { _, _ = fault.RemoveFaultPoint(context.Background(), point) }()
	require.NoError(t, fault.AddFaultPoint(ctx, waiters, ":::", "getwaiters", 0, point, false))
	defer func() { _, _ = fault.RemoveFaultPoint(context.Background(), waiters) }()
	done := make(chan error, 1)
	go func() {
		_, err := conn.ExecContext(ctx, stmt)
		done <- err
	}()
	barrierCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		if n, _, ok := fault.TriggerFault(waiters); ok && n == 1 {
			break
		}
		select {
		case err := <-done:
			t.Fatalf("ADD returned before reaching %s: %v", point, err)
		case <-barrierCtx.Done():
			t.Fatalf("waiting for ADD at %s: %v", point, barrierCtx.Err())
		case <-tick.C:
		}
	}
	whilePaused()
	_, err := fault.RemoveFaultPoint(ctx, point)
	require.NoError(t, err)
	select {
	case err := <-done:
		waitForAuthCatalogReplay(t, ctx, cluster)
		return err
	case <-ctx.Done():
		t.Fatal("ADD failed to terminate")
		return ctx.Err()
	}
}

func TestInstantAddRespectsTenantGlobalValue(t *testing.T) {
	runAuthenticatedClusterTest(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
		defer cancel()
		cn1, err := cluster.GetCNService(0)
		require.NoError(t, err)
		cn2, err := cluster.GetCNService(1)
		require.NoError(t, err)
		admin, err := sql.Open("mysql", issue27487DSN(cn1.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer admin.Close()
		const tenant = "instant_add_gate_tenant"
		_, _ = admin.ExecContext(ctx, "drop publication if exists instant_add_cross_pub")
		_, _ = admin.ExecContext(ctx, "drop account if exists "+tenant)
		defer func() {
			cleanup, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			for _, stmt := range []string{
				"drop publication if exists instant_add_cross_pub",
				"drop account if exists " + tenant,
			} {
				if _, cleanupErr := admin.ExecContext(cleanup, stmt); cleanupErr != nil {
					t.Errorf("cleanup %s failed: %v", stmt, cleanupErr)
				}
			}
			if _, cleanupErr := admin.ExecContext(cleanup, "set global enable_instant_add_column=0"); cleanupErr != nil {
				t.Errorf("cleanup switch reset failed: %v", cleanupErr)
			}
		}()
		_, err = admin.ExecContext(ctx, "create account "+tenant+" admin_name 'admin' identified by '111'")
		require.NoError(t, err)
		_, err = admin.ExecContext(ctx, "set global enable_instant_add_column=1")
		require.NoError(t, err)
		open := func(port int64) *sql.Conn {
			t.Helper()
			db, err := sql.Open("mysql", fmt.Sprintf("%s#admin#accountadmin:111@tcp(127.0.0.1:%d)/", tenant, port))
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })
			conn, err := db.Conn(ctx)
			require.NoError(t, err)
			t.Cleanup(func() { _ = conn.Close() })
			return conn
		}
		waitForAuthCatalogReplay(t, ctx, cluster)
		first, second := open(cn1.GetServiceConfig().CN.Frontend.Port), open(cn2.GetServiceConfig().CN.Frontend.Port)
		_, err = second.ExecContext(ctx, "set global enable_instant_add_column=1")
		require.NoError(t, err)
		for _, stmt := range []string{
			"create database gate_tenant",
			"create table gate_tenant.t(a int primary key)",
		} {
			_, err = first.ExecContext(ctx, stmt)
			require.NoError(t, err, stmt)
		}
		var enabled int
		require.NoError(t, second.QueryRowContext(ctx, "select @@global.enable_instant_add_column").Scan(&enabled))
		require.Equal(t, 1, enabled)
		err = pauseInstantAdd(t, ctx, cluster, second, "t", "alter table gate_tenant.t add b int, algorithm=instant", func() {
			_, err := first.ExecContext(ctx, "set global enable_instant_add_column=0")
			require.NoError(t, err)
		})
		require.ErrorContains(t, err, "disabled by enable_instant_add_column")
		require.NoError(t, admin.QueryRowContext(ctx, "select @@global.enable_instant_add_column").Scan(&enabled))
		require.Equal(t, 1, enabled, "the system account is still enabled")

		_, err = first.ExecContext(ctx, "set global enable_instant_add_column=1")
		require.NoError(t, err)
		_, err = admin.ExecContext(ctx, "create publication instant_add_cross_pub database gate_tenant table t account "+tenant)
		require.NoError(t, err)
		_, err = first.ExecContext(ctx, "alter table gate_tenant.t add b int, algorithm=instant")
		require.ErrorContains(t, err, "covered by CDC or a publication")
	})
}

func TestInstantAddHiddenColumnOrderWritesAndLoad(t *testing.T) {
	runAuthenticatedClusterTest(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
		defer cancel()
		cn1, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", issue27487DSN(cn1.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		const dbName = "instant_add_hidden_order_test"
		_, _ = conn.ExecContext(ctx, "drop database if exists "+dbName)
		defer func() {
			cleanup, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			if _, cleanupErr := conn.ExecContext(cleanup, "drop database if exists "+dbName); cleanupErr != nil {
				t.Errorf("cleanup drop database failed: %v", cleanupErr)
			}
			if _, cleanupErr := conn.ExecContext(cleanup, "set global enable_instant_add_column = 0"); cleanupErr != nil {
				t.Errorf("cleanup switch reset failed: %v", cleanupErr)
			}
		}()

		for _, stmt := range []string{
			"set session transaction_isolation = 'READ-COMMITTED'",
			"set global enable_instant_add_column = 1",
			"create database " + dbName,
			"use " + dbName,
		} {
			_, err = conn.ExecContext(ctx, stmt)
			require.NoError(t, err, stmt)
		}

		// P0-1: composite PK table with Instant ADD COLUMN places the new visible
		// column after hidden __mo_cpkey_col. NULL writes to the new column must
		// succeed across INSERT, INSERT..SELECT, REPLACE, ODKU, LOAD DATA, CLONE,
		// and DATA BRANCH MERGE, while NOT NULL key violations are still rejected.
		t.Run("P0_1_composite_pk_instant_add_writes", func(t *testing.T) {
			for _, stmt := range []string{
				"create table cpk_t (a int not null, b int not null, primary key (a, b))",
				"insert into cpk_t values (1, 1)",
				"alter table cpk_t add column c int, algorithm=instant",
				"alter table cpk_t add column d varchar(16), algorithm=instant",
				"insert into cpk_t (a, b) values (2, 2)",
				"insert into cpk_t values (3, 3, null, 'hi')",
				"create table cpk_src (a int, b int)",
				"insert into cpk_src values (4, 4)",
				"insert into cpk_t (a, b) select a, b from cpk_src",
				"replace into cpk_t (a, b, c) values (1, 1, null)",
				"insert into cpk_t (a, b, c) values (2, 2, null) on duplicate key update d = 'odku'",
				"update cpk_t set c = 99 where a = 3",
			} {
				_, err := conn.ExecContext(ctx, stmt)
				require.NoError(t, err, stmt)
			}

			// Verify intermediate INSERT..SELECT row (4,4) and UPDATE value (3,3,99)
			// before mutating/deleting them so no-op bugs cannot hide.
			var c3 sql.NullInt64
			require.NoError(t, conn.QueryRowContext(ctx, "select c from cpk_t where a = 3 and b = 3").Scan(&c3))
			require.True(t, c3.Valid && c3.Int64 == 99, "expected updated c=99 for (3,3)")
			var cnt4 int
			require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from cpk_t where a = 4 and b = 4 and c is null and d is null").Scan(&cnt4))
			require.Equal(t, 1, cnt4, "expected INSERT..SELECT row (4,4,NULL,NULL)")

			for _, stmt := range []string{
				"update cpk_t set c = null where a = 3",
				"delete from cpk_t where a = 4",
			} {
				_, err := conn.ExecContext(ctx, stmt)
				require.NoError(t, err, stmt)
			}

			// NOT NULL primary key column must still reject NULL with MySQL 1048.
			_, err := conn.ExecContext(ctx, "insert into cpk_t values (null, 5, 1, 'x')")
			require.ErrorContains(t, err, "1048")
			require.ErrorContains(t, err, "Column 'a' cannot be null")

			// CLONE preserves evolved layout and must also accept NULL writes.
			for _, stmt := range []string{
				"create table cpk_clone clone cpk_t",
				"insert into cpk_clone (a, b) values (6, 6)",
			} {
				_, err := conn.ExecContext(ctx, stmt)
				require.NoError(t, err, stmt)
			}
			var cloneCnt int
			require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from cpk_clone where a = 6 and b = 6 and c is null and d is null").Scan(&cloneCnt))
			require.Equal(t, 1, cloneCnt)

			// Mixed-case composite PK columns exercise OriginName matching in
			// BatchDataNotNullCheck when hidden __mo_cpkey_col sits before C.
			for _, stmt := range []string{
				"create table cpk_mixed (A int not null, B int not null, primary key (A, B))",
				"alter table cpk_mixed add column C int, algorithm=instant",
				"insert into cpk_mixed (A, B) values (1, 1)",
			} {
				_, err := conn.ExecContext(ctx, stmt)
				require.NoError(t, err, stmt)
			}
			var mA, mB int
			var mC sql.NullInt64
			require.NoError(t, conn.QueryRowContext(ctx, "select A, B, C from cpk_mixed where A = 1 and B = 1").Scan(&mA, &mB, &mC))
			require.Equal(t, 1, mA)
			require.Equal(t, 1, mB)
			require.False(t, mC.Valid)

			// DATA BRANCH MERGE on composite PK evolved table.
			for _, stmt := range []string{
				"data branch create table cpk_br from cpk_t",
				"insert into cpk_br (a, b) values (7, 7)",
				"data branch merge cpk_br into cpk_t",
			} {
				_, err := conn.ExecContext(ctx, stmt)
				require.NoError(t, err, stmt)
			}

			rows, err := conn.QueryContext(ctx, "select a, b, c, d from cpk_t order by a, b")
			require.NoError(t, err)
			defer rows.Close()
			var got []string
			for rows.Next() {
				var a, b int
				var c sql.NullInt64
				var d sql.NullString
				require.NoError(t, rows.Scan(&a, &b, &c, &d))
				cStr := "NULL"
				if c.Valid {
					cStr = fmt.Sprintf("%d", c.Int64)
				}
				dStr := "NULL"
				if d.Valid {
					dStr = d.String
				}
				got = append(got, fmt.Sprintf("%d,%d,%s,%s", a, b, cStr, dStr))
			}
			require.NoError(t, rows.Err())
			require.Equal(t, []string{
				"1,1,NULL,NULL",
				"2,2,NULL,odku",
				"3,3,NULL,hi",
				"7,7,NULL,NULL",
			}, got)
		})

		// P0-2: LOAD DATA without a column list on evolved tables whose hidden
		// key/cluster column precedes newly added visible columns (fake PK,
		// composite PK, composite CLUSTER BY), across 1 and 2 added columns and
		// both CSV and JSONLINE formats.
		t.Run("P0_2_load_data_without_column_list", func(t *testing.T) {
			// Fake-PK (no explicit PK) table with 1 and 2 instant-added columns.
			for _, stmt := range []string{
				"create table load_fake (a int)",
				"alter table load_fake add column b int, algorithm=instant",
				`load data inline format='csv', data='1,10\n2,\\N\n' into table load_fake fields terminated by ','`,
				"alter table load_fake add column c varchar(16), algorithm=instant",
				`load data inline format='csv', data='3,30,three\n4,\\N,\\N\n' into table load_fake fields terminated by ','`,
				`load data inline format='jsonline', data='{"a":5,"b":50,"c":"five"}\n', jsontype='object' into table load_fake`,
				`load data inline format='csv', data='6,60\n' into table load_fake fields terminated by ',' (a, b)`,
				`load data inline format='csv', data='7,0,seven\n' into table load_fake fields terminated by ',' set b = nullif(b, 0)`,
			} {
				_, err := conn.ExecContext(ctx, stmt)
				require.NoError(t, err, stmt)
			}

			rows, err := conn.QueryContext(ctx, "select a, b, c from load_fake order by a")
			require.NoError(t, err)
			defer rows.Close()
			var gotFake []string
			for rows.Next() {
				var a int
				var b sql.NullInt64
				var c sql.NullString
				require.NoError(t, rows.Scan(&a, &b, &c))
				bStr, cStr := "NULL", "NULL"
				if b.Valid {
					bStr = fmt.Sprintf("%d", b.Int64)
				}
				if c.Valid {
					cStr = c.String
				}
				gotFake = append(gotFake, fmt.Sprintf("%d,%s,%s", a, bStr, cStr))
			}
			require.NoError(t, rows.Err())
			require.Equal(t, []string{
				"1,10,NULL",
				"2,NULL,NULL",
				"3,30,three",
				"4,NULL,NULL",
				"5,50,five",
				"6,60,NULL",
				"7,NULL,seven",
			}, gotFake)

			// Composite PK table with 2 instant-added columns.
			for _, stmt := range []string{
				"create table load_cpk (a int, b int, primary key (a, b))",
				"alter table load_cpk add column c int, algorithm=instant",
				"alter table load_cpk add column d varchar(16), algorithm=instant",
				`load data inline format='csv', data='1,2,3,ok\n4,5,\\N,\\N\n' into table load_cpk fields terminated by ','`,
			} {
				_, err := conn.ExecContext(ctx, stmt)
				require.NoError(t, err, stmt)
			}
			rows2, err := conn.QueryContext(ctx, "select a, b, c, d from load_cpk order by a, b")
			require.NoError(t, err)
			defer rows2.Close()
			var gotCPK []string
			for rows2.Next() {
				var a, b int
				var c sql.NullInt64
				var d sql.NullString
				require.NoError(t, rows2.Scan(&a, &b, &c, &d))
				cStr, dStr := "NULL", "NULL"
				if c.Valid {
					cStr = fmt.Sprintf("%d", c.Int64)
				}
				if d.Valid {
					dStr = d.String
				}
				gotCPK = append(gotCPK, fmt.Sprintf("%d,%d,%s,%s", a, b, cStr, dStr))
			}
			require.NoError(t, rows2.Err())
			require.Equal(t, []string{"1,2,3,ok", "4,5,NULL,NULL"}, gotCPK)

			// Composite CLUSTER BY table with 2 instant-added columns.
			for _, stmt := range []string{
				"create table load_cb (a int, b int) cluster by (a, b)",
				"alter table load_cb add column c int, algorithm=instant",
				"alter table load_cb add column d varchar(16), algorithm=instant",
				`load data inline format='csv', data='10,20,30,cb\n40,50,\\N,\\N\n' into table load_cb fields terminated by ','`,
			} {
				_, err := conn.ExecContext(ctx, stmt)
				require.NoError(t, err, stmt)
			}
			rows3, err := conn.QueryContext(ctx, "select a, b, c, d from load_cb order by a, b")
			require.NoError(t, err)
			defer rows3.Close()
			var gotCB []string
			for rows3.Next() {
				var a, b int
				var c sql.NullInt64
				var d sql.NullString
				require.NoError(t, rows3.Scan(&a, &b, &c, &d))
				cStr, dStr := "NULL", "NULL"
				if c.Valid {
					cStr = fmt.Sprintf("%d", c.Int64)
				}
				if d.Valid {
					dStr = d.String
				}
				gotCB = append(gotCB, fmt.Sprintf("%d,%d,%s,%s", a, b, cStr, dStr))
			}
			require.NoError(t, rows3.Err())
			require.Equal(t, []string{"10,20,30,cb", "40,50,NULL,NULL"}, gotCB)
		})
	})
}

func TestInstantAddForeignKeyAndLegacyDMLOrder(t *testing.T) {
	runAuthenticatedClusterTest(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
		defer cancel()
		cn1, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", issue27487DSN(cn1.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		const dbName = "instant_add_fk_legacy_dml_test"
		_, _ = conn.ExecContext(ctx, "drop database if exists "+dbName)
		defer func() {
			cleanup, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			if _, cleanupErr := conn.ExecContext(cleanup, "drop database if exists "+dbName); cleanupErr != nil {
				t.Errorf("cleanup drop database failed: %v", cleanupErr)
			}
			if _, cleanupErr := conn.ExecContext(cleanup, "set global enable_instant_add_column = 0"); cleanupErr != nil {
				t.Errorf("cleanup switch reset failed: %v", cleanupErr)
			}
		}()

		for _, stmt := range []string{
			"set session transaction_isolation = 'READ-COMMITTED'",
			"set global enable_instant_add_column = 1",
			"create database " + dbName,
			"use " + dbName,
		} {
			_, err = conn.ExecContext(ctx, stmt)
			require.NoError(t, err, stmt)
		}

		t.Run("H1_evolved_child_add_fk_cpk", func(t *testing.T) {
			for _, stmt := range []string{
				"create table p_cpk (id int primary key)",
				"create table c_cpk (a int, b int, pid int, primary key (a, b))",
				"insert into p_cpk values (1), (2)",
				"insert into c_cpk values (1, 1, 1)",
				"alter table c_cpk add column n int, algorithm=instant",
			} {
				_, err := conn.ExecContext(ctx, stmt)
				require.NoError(t, err, stmt)
			}

			var beforeID uint64
			require.NoError(t, conn.QueryRowContext(ctx,
				"select rel_id from mo_catalog.mo_tables where reldatabase = ? and relname = 'c_cpk'", dbName).Scan(&beforeID))

			// Explicit ALGORITHM=INPLACE must be rejected on an evolved table.
			_, err := conn.ExecContext(ctx,
				"alter table c_cpk add constraint fk_c_cpk foreign key (pid) references p_cpk(id) on delete set null, algorithm=inplace")
			require.Error(t, err, "explicit INPLACE ADD FOREIGN KEY must fail on evolved table")

			// Default ADD FOREIGN KEY must rebuild via COPY (new rel_id, canonical layout).
			_, err = conn.ExecContext(ctx,
				"alter table c_cpk add constraint fk_c_cpk foreign key (pid) references p_cpk(id) on delete set null")
			require.NoError(t, err)

			var afterID uint64
			require.NoError(t, conn.QueryRowContext(ctx,
				"select rel_id from mo_catalog.mo_tables where reldatabase = ? and relname = 'c_cpk'", dbName).Scan(&afterID))
			require.NotEqual(t, beforeID, afterID, "ADD FOREIGN KEY on evolved table must rebuild via COPY")

			for _, stmt := range []string{
				"insert into c_cpk values (2, 2, 2, 10)",
				"delete from p_cpk where id = 2",
			} {
				_, err := conn.ExecContext(ctx, stmt)
				require.NoError(t, err, stmt)
			}

			var pid sql.NullInt64
			var n sql.NullInt64
			require.NoError(t, conn.QueryRowContext(ctx,
				"select pid, n from c_cpk where a = 2 and b = 2").Scan(&pid, &n))
			require.False(t, pid.Valid, "expected ON DELETE SET NULL to set pid=NULL")
			require.True(t, n.Valid && n.Int64 == 10, "expected n=10 preserved")

			// Once c_cpk has an FK, subsequent instant ADD COLUMN must be rejected.
			_, err = conn.ExecContext(ctx, "alter table c_cpk add column x int, algorithm=instant")
			require.Error(t, err)
			require.ErrorContains(t, err, "foreign keys")

			// Non-evolved table must still allow INPLACE ADD FOREIGN KEY without changing rel_id.
			for _, stmt := range []string{
				"create table c_plain (a int, b int, pid int, primary key (a, b))",
			} {
				_, err := conn.ExecContext(ctx, stmt)
				require.NoError(t, err, stmt)
			}
			var plainBefore, plainAfter uint64
			require.NoError(t, conn.QueryRowContext(ctx,
				"select rel_id from mo_catalog.mo_tables where reldatabase = ? and relname = 'c_plain'", dbName).Scan(&plainBefore))
			_, err = conn.ExecContext(ctx,
				"alter table c_plain add constraint fk_c_plain foreign key (pid) references p_cpk(id) on delete set null, algorithm=inplace")
			require.NoError(t, err)
			require.NoError(t, conn.QueryRowContext(ctx,
				"select rel_id from mo_catalog.mo_tables where reldatabase = ? and relname = 'c_plain'", dbName).Scan(&plainAfter))
			require.Equal(t, plainBefore, plainAfter, "ordinary table ADD FOREIGN KEY must remain INPLACE")
		})

		t.Run("H1_evolved_child_add_fk_cluster_by", func(t *testing.T) {
			for _, stmt := range []string{
				"create table p_cb (id int primary key)",
				"create table c_cb (a int, b int, pid int) cluster by (a, b)",
				"create table c_cb_plain (a int, b int, pid int, foreign key (pid) references p_cb(id) on delete set null) cluster by (a, b)",
				"insert into p_cb values (1), (2)",
				"alter table c_cb add column n int, algorithm=instant",
				"alter table c_cb add constraint fk_c_cb foreign key (pid) references p_cb(id) on delete set null",
				"insert into c_cb values (1, 1, 1, 42)",
				"insert into c_cb_plain values (2, 2, 2)",
				"delete from p_cb where id in (1, 2)",
			} {
				_, err := conn.ExecContext(ctx, stmt)
				require.NoError(t, err, stmt)
			}
			var pid, n sql.NullInt64
			require.NoError(t, conn.QueryRowContext(ctx,
				"select pid, n from c_cb where a = 1 and b = 1").Scan(&pid, &n))
			require.False(t, pid.Valid)
			require.True(t, n.Valid && n.Int64 == 42)
			var plainPid sql.NullInt64
			require.NoError(t, conn.QueryRowContext(ctx,
				"select pid from c_cb_plain where a = 2 and b = 2").Scan(&plainPid))
			require.False(t, plainPid.Valid)
		})

		t.Run("H1_evolved_parent_referenced_by_child", func(t *testing.T) {
			for _, stmt := range []string{
				"create table p_evol (a int, b int, primary key (a, b))",
				"insert into p_evol values (1, 1), (2, 2)",
				"alter table p_evol add column n int, algorithm=instant",
				"create table c_ref (id int primary key, pa int, pb int, foreign key (pa, pb) references p_evol(a, b) on delete set null on update cascade)",
				"insert into c_ref values (1, 1, 1), (2, 2, 2)",
				"update p_evol set a = 10, n = 77 where a = 1 and b = 1",
				"delete from p_evol where a = 2 and b = 2",
			} {
				_, err := conn.ExecContext(ctx, stmt)
				require.NoError(t, err, stmt)
			}
			var pa1, pb1 sql.NullInt64
			require.NoError(t, conn.QueryRowContext(ctx, "select pa, pb from c_ref where id = 1").Scan(&pa1, &pb1))
			require.True(t, pa1.Valid && pa1.Int64 == 10 && pb1.Valid && pb1.Int64 == 1)
			var pa2, pb2 sql.NullInt64
			require.NoError(t, conn.QueryRowContext(ctx, "select pa, pb from c_ref where id = 2").Scan(&pa2, &pb2))
			require.False(t, pa2.Valid, "expected pa=NULL after ON DELETE SET NULL")
			require.False(t, pb2.Valid, "expected pb=NULL after ON DELETE SET NULL")
			var pN sql.NullInt64
			require.NoError(t, conn.QueryRowContext(ctx, "select n from p_evol where a = 10 and b = 1").Scan(&pN))
			require.True(t, pN.Valid && pN.Int64 == 77, "expected updated n=77 on evolved parent")
		})

		t.Run("M1_cluster_by_no_pk_odku", func(t *testing.T) {
			for _, stmt := range []string{
				"create table cb_odku (a int, b int) cluster by (a, b)",
				"insert into cb_odku values (1, 2)",
				"alter table cb_odku add column c int, algorithm=instant",
				"insert into cb_odku values (3, 4, 5) on duplicate key update c = 6",
				"insert into cb_odku values (7, 8, null) on duplicate key update c = 9",
			} {
				_, err := conn.ExecContext(ctx, stmt)
				require.NoError(t, err, stmt)
			}
			rows, err := conn.QueryContext(ctx, "select a, b, c from cb_odku order by a, b")
			require.NoError(t, err)
			defer rows.Close()
			var got []string
			for rows.Next() {
				var a, b int
				var c sql.NullInt64
				require.NoError(t, rows.Scan(&a, &b, &c))
				cStr := "NULL"
				if c.Valid {
					cStr = fmt.Sprintf("%d", c.Int64)
				}
				got = append(got, fmt.Sprintf("%d,%d,%s", a, b, cStr))
			}
			require.NoError(t, rows.Err())
			require.Equal(t, []string{"1,2,NULL", "3,4,5", "7,8,NULL"}, got)
		})
	})
}
