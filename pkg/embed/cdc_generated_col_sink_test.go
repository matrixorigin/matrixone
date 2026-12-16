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

package embed

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/cdc"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	runtime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	executor "github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// discoverGeneratedCDCTask removes only the production scanner's fixed wait
// from value/replay witnesses. The task must have registered its real callback
// (or already created a watermark through normal discovery), before we ask the
// owning CN to scan its real catalog. No detector reset or private cluster is
// needed. The original row, error, and durable watermark assertions still
// prove pipeline behavior; a completed scan alone is never a success oracle.
func discoverGeneratedCDCTask(t *testing.T, ctx context.Context, db *sql.DB, cnID, task string) string {
	t.Helper()
	detector := cdc.GetTableDetector(cnID)
	var id string
	var watermarks int
	readWatermarks := func() error {
		return db.QueryRowContext(ctx, "SELECT COUNT(*) FROM mo_catalog.mo_cdc_watermark WHERE task_id=?", id).Scan(&watermarks)
	}
	require.Eventuallyf(t, func() bool {
		if err := db.QueryRowContext(ctx, "SELECT task_id FROM mo_catalog.mo_cdc_task WHERE account_id=0 AND task_name=?", task).Scan(&id); err != nil {
			return false
		}
		return readWatermarks() == nil && (watermarks > 0 || detector.IsTaskRegistered(id))
	}, 45*time.Second, 100*time.Millisecond, "CDC task %s must register for table discovery", task)
	if watermarks > 0 {
		return id
	}
	if err := cdc.RunTableDetectorScanForTest(cnID); err != nil {
		// A normal scan may have completed/unregistered the task between
		// the readiness observation and our scan. Accept that race only
		// if the exact task's real watermark row now exists.
		require.NoError(t, readWatermarks())
		require.Positivef(t, watermarks, "CDC task %s: forced real scan failed: %v", task, err)
	}
	return id
}

// flushGeneratedWatermarks drains the real watermark updater once, so a
// persisted-watermark poll does not wait for the next periodic flush. The
// poll that follows still reads only the committed catalog row and keeps its
// own predicate; a write enqueued after this flush still lands on the
// periodic cadence.
func flushGeneratedWatermarks(t *testing.T, ctx context.Context, cn ServiceOperator) {
	t.Helper()
	updater := cdc.CDCWatermarkUpdaterFromRuntime(runtime.ServiceRuntime(cn.ServiceID()))
	require.NotNil(t, updater)
	require.NoError(t, updater.ForceFlush(ctx))
}

// These value checks need durable progress, not a particular cron interval.
// Drain the real updater once and only accept a committed catalog watermark.
// A reader that has not enqueued the write yet still has to catch up normally.
func awaitGeneratedCheckpoint(t *testing.T, ctx context.Context, cn ServiceOperator, timeout time.Duration, fence types.TS, read func(context.Context) (string, error)) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	updater := cdc.CDCWatermarkUpdaterFromRuntime(runtime.ServiceRuntime(cn.ServiceID()))
	require.NotNil(t, updater)
	require.NoError(t, updater.ForceFlush(ctx))
	var wm string
	var readErr error
	err := util.RetryWithInterval(ctx, func() (bool, error) {
		wm, readErr = read(ctx)
		ts, ok := parseFenceTS(wm)
		return readErr == nil && ok && !ts.IsEmpty() && !ts.LT(&fence), nil
	}, 300*time.Millisecond)
	require.NoError(t, err, "durable watermark %q must cover %s (last read error: %v)", wm, fence.ToString(), readErr)
	return wm
}

type genSinkRow struct {
	id, a, g, gv, h int64
	b, gs           string
}

// TestCDCGeneratedColumnMiddleSinkSnapshotAndIncremental runs a real MO-to-MO
// CDC task on an embedded cluster against a source table whose generated
// column sits between replicated base columns. Before the sink fix the task
// rejects every generated-column assignment with moerr 20301 and the
// watermark stays at 0-0; after the fix base columns replicate unchanged and
// the target recomputes the generated values itself, for both the initial
// snapshot and incremental tail changes, with the persisted checkpoint
// strictly advancing past the snapshot one. The fixture registers each
// acquired resource for teardown immediately after creating it, so a setup
// failure mid-fixture still cleans everything already built. The unchanged
// generated-free SQL contract is asserted separately at the builder level.
func TestCDCGeneratedColumnMiddleSinkSnapshotAndIncremental(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		port := int(cn.GetServiceConfig().CN.Frontend.Port)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", port))
		require.NoError(t, err)
		// Registered first so every per-acquisition cleanup below still runs
		// against a live connection; the defers run LIFO after it.
		defer db.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
		defer cancel()

		// Every teardown step reports unexpected failures instead of
		// discarding them, so a broken cleanup surfaces as a checkable
		// postcondition even when the test body already passed.
		cleanupExec := func(step, query string) func() {
			return func() {
				cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cleanupCancel()
				if _, err := db.ExecContext(cleanupCtx, query); err != nil {
					t.Errorf("cleanup %s failed: %v", step, err)
				}
			}
		}

		// Each acquisition registers its cleanup immediately. Defers run in
		// LIFO order, so teardown drops the CDC task first, then the PITR,
		// then the databases, each on its own bounded context.
		require.NoError(t, execSQL(ctx, db, "CREATE DATABASE cdc_gen_src"))
		defer cleanupExec("drop source database", "DROP DATABASE IF EXISTS cdc_gen_src")()
		require.NoError(t, execSQL(ctx, db, "CREATE DATABASE cdc_gen_sink"))
		defer cleanupExec("drop sink database", "DROP DATABASE IF EXISTS cdc_gen_sink")()
		// g is a generated INT column in a MIDDLE position between replicated
		// base columns, gs is a STORED generated geometry column and gv is a
		// VIRTUAL generated column in front of the trailing generated h, so a
		// wrong column projection shifts b values and makes every misalignment
		// observable through distinguishable base values. The geometry slot is
		// also of a type the generic extractor cannot decode, so the real
		// routed CDC batches prove generated slots are skipped without being
		// decoded, stored or virtual alike. The generated DDL must stay
		// identical on the CDC-created target.
		require.NoError(t, execSQL(ctx, db,
			"CREATE TABLE cdc_gen_src.t (id INT PRIMARY KEY, a INT, g INT GENERATED ALWAYS AS (a + 1) STORED, b VARCHAR(32), gs GEOMETRY GENERATED ALWAYS AS (ST_GeomFromText('POINT(1 2)')) STORED, gv INT GENERATED ALWAYS AS (a + 2) VIRTUAL, h INT GENERATED ALWAYS AS (a * 10) STORED)"))

		// Snapshot payload exists before the task starts.
		require.NoError(t, execSQL(ctx, db, "INSERT INTO cdc_gen_src.t (id, a, b) VALUES (1, 10, 'alpha'), (2, 20, 'beta'), (3, 30, 'gamma')"))
		// The geometry generated expression is constant, so the exact WKT the
		// source materializes is also what the target must recompute; read it
		// once instead of hardcoding MO's WKT spacing.
		var wantGSText string
		require.NoError(t, db.QueryRowContext(ctx,
			"SELECT ST_AsText(gs) FROM cdc_gen_src.t WHERE id = 1").Scan(&wantGSText))
		require.Contains(t, strings.ToUpper(wantGSText), "POINT",
			"stored geometry generated column must materialize a readable point")

		uri := fmt.Sprintf("mysql://dump:111@127.0.0.1:%d", port)
		// The CDC task framework requires a PITR of at least 2 hours covering
		// the routed source tables (same contract as the CDC identity BVT).
		require.NoError(t, execSQL(ctx, db, "CREATE PITR cdc_gen_pitr FOR DATABASE cdc_gen_src RANGE 2 'h'"))
		defer cleanupExec("drop pitr", "DROP PITR IF EXISTS cdc_gen_pitr")()
		require.NoError(t, execSQL(ctx, db, fmt.Sprintf(
			"CREATE CDC cdc_gen_task '%s' 'matrixone' '%s' 'cdc_gen_src.t:cdc_gen_sink.t' {'Level'='table'}",
			uri, uri)))
		defer cleanupExec("drop cdc task", "DROP CDC TASK cdc_gen_task")()
		discoverGeneratedCDCTask(t, ctx, db, cn.ServiceID(), "cdc_gen_task")

		readGen := func() []genSinkRow {
			rows, err := db.QueryContext(ctx, "SELECT id, a, g, b, ST_AsText(gs), gv, h FROM cdc_gen_sink.t ORDER BY id")
			if err != nil {
				return nil
			}
			defer rows.Close()
			var out []genSinkRow
			for rows.Next() {
				var r genSinkRow
				if rows.Scan(&r.id, &r.a, &r.g, &r.b, &r.gs, &r.gv, &r.h) != nil {
					return nil
				}
				out = append(out, r)
			}
			if rows.Err() != nil {
				return nil
			}
			return out
		}
		watermarkFor := func(table string) (string, bool) {
			var wm string
			err := db.QueryRowContext(ctx,
				"SELECT w.watermark FROM mo_catalog.mo_cdc_watermark AS w JOIN mo_catalog.mo_cdc_task AS t "+
					"ON t.account_id = w.account_id AND t.task_id = w.task_id "+
					"WHERE t.task_name = 'cdc_gen_task' AND w.db_name = 'cdc_gen_src' AND w.table_name = '"+table+"'").Scan(&wm)
			return wm, err == nil
		}
		// parseCheckpoint mirrors the persisted "physical-logical" watermark
		// format from pkg/cdc (parseWatermarkTS) without panicking on
		// transient values observed while polling.
		parseCheckpoint := func(wm string) (types.TS, bool) {
			physical, logical, ok := strings.Cut(wm, "-")
			if !ok || physical == "" || logical == "" || strings.Contains(logical, "-") {
				return types.TS{}, false
			}
			p, err := strconv.ParseInt(physical, 10, 64)
			if err != nil || p < 0 {
				return types.TS{}, false
			}
			l, err := strconv.ParseUint(logical, 10, 32)
			if err != nil {
				return types.TS{}, false
			}
			return types.BuildTS(p, uint32(l)), true
		}
		taskState := func() string {
			var state string
			if err := db.QueryRowContext(ctx,
				"SELECT state FROM mo_catalog.mo_cdc_task WHERE task_name = 'cdc_gen_task'").Scan(&state); err != nil {
				return ""
			}
			return state
		}
		// sinkDiagnostics surfaces the persisted CDC task state and sink error
		// so a failing sync step fails with the real consumer error (before the
		// fix the target rejects the generated column with moerr 20301).
		sinkDiagnostics := func() string {
			var msgs []string
			rows, qerr := db.QueryContext(ctx,
				"SELECT w.table_name, IFNULL(w.err_msg, '') FROM mo_catalog.mo_cdc_watermark AS w "+
					"JOIN mo_catalog.mo_cdc_task AS t ON t.account_id = w.account_id AND t.task_id = w.task_id "+
					"WHERE t.task_name = 'cdc_gen_task'")
			if qerr == nil {
				defer rows.Close()
				for rows.Next() {
					var table, msg string
					if rows.Scan(&table, &msg) == nil && msg != "" {
						msgs = append(msgs, table+": "+msg)
					}
				}
				if err := rows.Err(); err != nil {
					msgs = append(msgs, "watermark-query-error: "+err.Error())
				}
			}
			return fmt.Sprintf("task state=%q, watermark err_msgs=%v", taskState(), msgs)
		}

		// Snapshot: base values replicate; the target computes g and h itself.
		wantGenSnapshot := []genSinkRow{
			{id: 1, a: 10, g: 11, gs: wantGSText, gv: 12, h: 100, b: "alpha"},
			{id: 2, a: 20, g: 21, gs: wantGSText, gv: 22, h: 200, b: "beta"},
			{id: 3, a: 30, g: 31, gs: wantGSText, gv: 32, h: 300, b: "gamma"},
		}
		if !assert.Eventually(t, func() bool {
			return reflect.DeepEqual(readGen(), wantGenSnapshot)
		}, 90*time.Second, 500*time.Millisecond,
			"snapshot must sync base columns and let the target recompute generated columns") {
			require.FailNow(t, "generated-column snapshot sync failed", sinkDiagnostics())
		}

		// The persisted snapshot checkpoint must be a real timestamp, not the
		// initial 0-0 from before any sink transaction committed.
		var snapshotCheckpoint string
		flushGeneratedWatermarks(t, ctx, cn)
		require.Eventually(t, func() bool {
			wm, ok := watermarkFor("t")
			if !ok {
				return false
			}
			checkpoint, parsed := parseCheckpoint(wm)
			snapshotCheckpoint = wm
			return parsed && !checkpoint.IsEmpty()
		}, 60*time.Second, 500*time.Millisecond,
			"persisted snapshot checkpoint must advance beyond the initial 0-0")

		// The CDC-created target preserves the generated DDL.
		var sinkTable, sinkDDL string
		require.NoError(t, db.QueryRowContext(ctx, "SHOW CREATE TABLE cdc_gen_sink.t").
			Scan(&sinkTable, &sinkDDL))
		require.Contains(t, sinkDDL, "GENERATED ALWAYS AS")

		// Incremental tail: insert, update, and delete must replay through the
		// same INSERT ... ON DUPLICATE KEY UPDATE sinker with aligned values.
		require.NoError(t, execSQL(ctx, db, "INSERT INTO cdc_gen_src.t (id, a, b) VALUES (4, 40, 'delta')"))
		require.NoError(t, execSQL(ctx, db, "UPDATE cdc_gen_src.t SET a = 25, b = 'beta2' WHERE id = 2"))
		require.NoError(t, execSQL(ctx, db, "DELETE FROM cdc_gen_src.t WHERE id = 1"))

		wantGenTail := []genSinkRow{
			{id: 2, a: 25, g: 26, gs: wantGSText, gv: 27, h: 250, b: "beta2"},
			{id: 3, a: 30, g: 31, gs: wantGSText, gv: 32, h: 300, b: "gamma"},
			{id: 4, a: 40, g: 41, gs: wantGSText, gv: 42, h: 400, b: "delta"},
		}
		if !assert.Eventually(t, func() bool {
			return reflect.DeepEqual(readGen(), wantGenTail)
		}, 90*time.Second, 500*time.Millisecond,
			"incremental changes must sync with aligned base values and target-computed generated values") {
			require.FailNow(t, "generated-column incremental sync failed", sinkDiagnostics())
		}

		// The persisted checkpoint must strictly advance past the snapshot
		// checkpoint once the incremental changes have been sunk.
		var tailCheckpoint string
		flushGeneratedWatermarks(t, ctx, cn)
		require.Eventually(t, func() bool {
			wm, ok := watermarkFor("t")
			if !ok {
				return false
			}
			tailCheckpoint = wm
			tailTS, parsed := parseCheckpoint(tailCheckpoint)
			if !parsed {
				return false
			}
			snapTS, snapParsed := parseCheckpoint(snapshotCheckpoint)
			return snapParsed && !snapTS.IsEmpty() && tailTS.GT(&snapTS)
		}, 60*time.Second, 500*time.Millisecond,
			"persisted checkpoint must strictly advance past the snapshot checkpoint")
		snapTS, snapParsed := parseCheckpoint(snapshotCheckpoint)
		tailTS, tailParsed := parseCheckpoint(tailCheckpoint)
		require.True(t, snapParsed && tailParsed && tailTS.GT(&snapTS),
			"persisted checkpoints must strictly advance: snapshot=%q tail=%q",
			snapshotCheckpoint, tailCheckpoint)
		require.Equal(t, cdc.CDCState_Running, taskState(),
			"task must remain running after generated-column sink sync")
		// Log the actual persisted checkpoints so the raw verbose evidence
		// carries the strict advance values for independent review.
		t.Logf("persisted checkpoints: snapshot=%q tail=%q (strict parsed advance verified)",
			snapshotCheckpoint, tailCheckpoint)
	})
}

// TestCDCGeneratedColumnSameIDRenameFence proves the per-DML projection
// fence against a genuine same-ID in-place target drift: after a target
// column rename that provably keeps the table identity, an attempted
// replication batch is rejected before any target DML or acknowledgement,
// the drifted row never lands, and the persisted checkpoint stays at its
// pre-drift value. The fence message names the drift explicitly so it stays
// distinguishable from table replacement.
func TestCDCGeneratedColumnSameIDRenameFence(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		port := int(cn.GetServiceConfig().CN.Frontend.Port)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", port))
		require.NoError(t, err)
		defer db.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
		defer cancel()
		cleanupExec := func(step, query string) func() {
			return func() {
				cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cleanupCancel()
				if _, err := db.ExecContext(cleanupCtx, query); err != nil {
					t.Errorf("cleanup %s failed: %v", step, err)
				}
			}
		}
		require.NoError(t, execSQL(ctx, db, "CREATE DATABASE cdc_gen_src2"))
		defer cleanupExec("drop source database", "DROP DATABASE IF EXISTS cdc_gen_src2")()
		require.NoError(t, execSQL(ctx, db, "CREATE DATABASE cdc_gen_sink2"))
		defer cleanupExec("drop sink database", "DROP DATABASE IF EXISTS cdc_gen_sink2")()
		require.NoError(t, execSQL(ctx, db,
			"CREATE TABLE cdc_gen_src2.t (id INT PRIMARY KEY, a INT, g INT GENERATED ALWAYS AS (a + 1) STORED, b VARCHAR(32))"))
		require.NoError(t, execSQL(ctx, db, "INSERT INTO cdc_gen_src2.t (id, a, b) VALUES (1, 10, 'alpha'), (2, 20, 'beta')"))
		uri := fmt.Sprintf("mysql://dump:111@127.0.0.1:%d", port)
		require.NoError(t, execSQL(ctx, db, "CREATE PITR cdc_gen_pitr2 FOR DATABASE cdc_gen_src2 RANGE 2 'h'"))
		defer cleanupExec("drop pitr", "DROP PITR IF EXISTS cdc_gen_pitr2")()
		require.NoError(t, execSQL(ctx, db, fmt.Sprintf(
			"CREATE CDC cdc_gen_fence_task '%s' 'matrixone' '%s' 'cdc_gen_src2.t:cdc_gen_sink2.t' {'Level'='table'}",
			uri, uri)))
		defer cleanupExec("drop cdc task", "DROP CDC TASK cdc_gen_fence_task")()
		discoverGeneratedCDCTask(t, ctx, db, cn.ServiceID(), "cdc_gen_fence_task")

		readSink := func() (int, string) {
			var b string
			rows, qerr := db.QueryContext(ctx, "SELECT id, b FROM cdc_gen_sink2.t ORDER BY id")
			if qerr != nil {
				return -1, qerr.Error()
			}
			defer rows.Close()
			var ids []int
			for rows.Next() {
				var id int
				var v string
				if rows.Scan(&id, &v) != nil {
					return -1, "scan"
				}
				ids = append(ids, id)
				b = v
			}
			_ = b
			if err := rows.Err(); err != nil {
				return -1, err.Error()
			}
			return len(ids), fmt.Sprint(ids)
		}
		watermarkFor := func() string {
			var wm string
			if err := db.QueryRowContext(ctx,
				"SELECT w.watermark FROM mo_catalog.mo_cdc_watermark AS w JOIN mo_catalog.mo_cdc_task AS t "+
					"ON t.account_id = w.account_id AND t.task_id = w.task_id "+
					"WHERE t.task_name = 'cdc_gen_fence_task' AND w.db_name = 'cdc_gen_src2' AND w.table_name = 't'").Scan(&wm); err != nil {
				return ""
			}
			return wm
		}
		taskState := func() string {
			var state string
			if err := db.QueryRowContext(ctx,
				"SELECT state FROM mo_catalog.mo_cdc_task WHERE task_name = 'cdc_gen_fence_task'").Scan(&state); err != nil {
				return ""
			}
			return state
		}
		sinkErr := func() string {
			var msg string
			_ = db.QueryRowContext(ctx,
				"SELECT IFNULL(w.err_msg, '') FROM mo_catalog.mo_cdc_watermark AS w JOIN mo_catalog.mo_cdc_task AS t "+
					"ON t.account_id = w.account_id AND t.task_id = w.task_id "+
					"WHERE t.task_name = 'cdc_gen_fence_task'").Scan(&msg)
			return msg
		}
		targetID := func() uint64 {
			tx, txErr := db.BeginTx(ctx, nil)
			if txErr != nil {
				require.FailNow(t, "identity call begin failed", txErr.Error())
			}
			defer func() { _ = tx.Rollback() }()
			var id uint64
			require.NoError(t, tx.QueryRowContext(ctx, "CALL mo_cdc_target_identity('cdc_gen_sink2', 't')").Scan(&id))
			return id
		}

		// Snapshot syncs first.
		var snapshotCheckpoint string
		require.Eventually(t, func() bool {
			count, ids := readSink()
			if count != 2 || !strings.Contains(ids, "1") || !strings.Contains(ids, "2") {
				return false
			}
			snapshotCheckpoint = watermarkFor()
			return snapshotCheckpoint != "" && snapshotCheckpoint != "0-0"
		}, 90*time.Second, 500*time.Millisecond, "snapshot must sync before the drift phase")

		// A marker row that must fully sync before the drift arms proves the
		// checkpoint boundary: everything at or below the marker is
		// acknowledged, so the only unacknowledged range after the fence is
		// the drifted row itself.
		require.NoError(t, execSQL(ctx, db, "INSERT INTO cdc_gen_src2.t (id, a, b) VALUES (10, 100, 'marker')"))
		require.Eventually(t, func() bool {
			count, _ := readSink()
			return count == 3
		}, 90*time.Second, 500*time.Millisecond, "the marker row must sync before the drift")
		// One incremental batch so a fence failure cannot be attributed to
		// snapshot-only state.
		require.NoError(t, execSQL(ctx, db, "INSERT INTO cdc_gen_src2.t (id, a, b) VALUES (3, 30, 'gamma')"))
		var preDriftCheckpoint string
		require.Eventually(t, func() bool {
			count, _ := readSink()
			if count != 4 {
				return false
			}
			preDriftCheckpoint = watermarkFor()
			return preDriftCheckpoint != "" && preDriftCheckpoint != snapshotCheckpoint
		}, 90*time.Second, 500*time.Millisecond,
			"marker plus tail batch must sync and advance the checkpoint before the drift")

		preDriftCheckpoint = watermarkFor()
		require.NotEmpty(t, preDriftCheckpoint, "the post-marker checkpoint must be readable")

		idBefore := targetID()

		// Same-ID in-place drift: rename an ordinary writable target column.
		// The table identity is preserved; only the guard's projection fence
		// can observe the change.
		require.NoError(t, execSQL(ctx, db, "ALTER TABLE cdc_gen_sink2.t RENAME COLUMN b TO b_renamed"))
		idAfter := targetID()
		require.Equal(t, idBefore, idAfter,
			"an INPLACE rename keeps the table id: the drift is invisible to the identity guard by design")

		// Attempted replication of a further row must be fenced before any
		// target DML. The sinker duty cycle advances the persisted checkpoint
		// with no-op polls, so the fenced invariant is that the checkpoint
		// FREEZES the moment the fence fires instead of progressing over the
		// drifted data - not bitwise equality with an earlier sample.
		// THE TOPOLOGICAL SCOPE that the timestamp-only collect hook cannot
		// carry itself: this fixture runs on the isolated single-CN embedded
		// launcher, and at this point exactly ONE table-level CDC task exists
		// in this cluster's catalog (the fence task; the replacement control
		// is created only much later). Every collect round the hook observes
		// in the armed window can therefore only belong to this one task's
		// single reader for THIS table - counted live, not assumed.
		cnCount := 0
		cluster.ForeachServices(func(svc ServiceOperator) bool {
			if svc.ServiceType() == metadata.ServiceType_CN {
				cnCount++
			}
			return true
		})
		require.Equal(t, 1, cnCount, "the fence fixture requires the isolated single-CN topology")
		var cdcTaskCount int
		require.NoError(t, db.QueryRowContext(ctx,
			"SELECT COUNT(*) FROM mo_catalog.mo_cdc_task").Scan(&cdcTaskCount))
		require.Equal(t, 1, cdcTaskCount,
			"exactly one CDC task (the fence task) must exist before the drift phases")

		// POSITIVE PRIOR OWNERSHIP on the ACTUAL runtime-owned updater: the
		// healthy reader owns this task's cached watermark right up to the
		// fence, so its cache entry must resolve before the drift phases
		// begin. The assertion below selects the pair that actually contains
		// the drift row's exact commit, so the key identity is bound to the
		// SAME fenced task/table/reader whose retirement the freeze sample
		// then waits for.
		var taskUUID string
		require.NoError(t, db.QueryRowContext(ctx,
			"SELECT task_id FROM mo_catalog.mo_cdc_task WHERE task_name = 'cdc_gen_fence_task'").Scan(&taskUUID))
		retirementKey := cdc.WatermarkKey{
			AccountId: 0, TaskId: taskUUID, DBName: "cdc_gen_src2", TableName: "t",
		}
		ownedUpdateBeforeDrift, ownershipErr := cdc.CDCWatermarkUpdaterFromRuntime(
			runtime.ServiceRuntime(cn.GetServiceConfig().CN.UUID)).GetFromCache(ctx, &retirementKey)
		require.NoError(t, ownershipErr,
			"the fenced reader must own its cached watermark before the drift phases begin")

		// THE ACTUAL FAILED RANGE: the existing isolated collect hook observes
		// every real source collection round (pkg/cdc/util.go CollectChanges
		// invokes it with the round boundaries before target execution). It is
		// armed HERE - BEFORE the drift write can become visible - so the
		// fenced reader cannot collect the drifted commit before the hook
		// installs, and EVERY observed pair is retained (never a blind
		// last-call capture that another collection could overwrite). The
		// assertions below select the one pair whose interval contains the
		// drift row's exact retained commit, which is exactly the fenced
		// round of that same task/table/reader.
		var mu sync.Mutex
		var collectPairs []types.TS
		restoreCollect := cdc.SetCDCCollectBoundaryHookForTest(func(from, to types.TS) {
			mu.Lock()
			collectPairs = append(collectPairs, from, to)
			mu.Unlock()
		})
		var disarmOnce sync.Once
		disarmCollect := func() { disarmOnce.Do(restoreCollect) }
		defer disarmCollect()

		// The drift row goes through an EXPLICIT internal transaction so
		// the test retains the write's own exact committed identity - the
		// commit metadata on the retained transaction operator AFTER the
		// commit - instead of a CN-wide latest-commit read that an unrelated
		// concurrent transaction can pollute (the in-tree pattern:
		// pkg/tests/testutils/test_utils.go ExecSQLWithMinCommittedTSAndAccount:
		// the same internal SQL executor, ExecTxn and retained operator).
		driftSQL := "INSERT INTO cdc_gen_src2.t (id, a, b) VALUES (9, 90, 'drift')"
		var driftTxnOp client.TxnOperator
		driftExec := cn.RawService().(cnservice.Service).GetSQLExecutor()
		driftCtx, driftCancel := context.WithTimeout(ctx, 30*time.Second)
		driftErr := driftExec.ExecTxn(
			driftCtx,
			func(txn executor.TxnExecutor) error {
				driftTxnOp = txn.Txn()
				res, execErr := txn.Exec(driftSQL, executor.StatementOption{})
				if execErr != nil {
					return execErr
				}
				res.Close()
				return nil
			},
			executor.Options{}.WithDatabase("cdc_gen_src2").WithAccountID(uint32(0)),
		)
		driftCancel()
		require.NoError(t, driftErr, "the drift row write must commit through its explicit internal transaction")
		require.NotNil(t, driftTxnOp, "the drift transaction operator must be retained after the commit")
		driftCommit := driftTxnOp.Txn().CommitTS
		require.False(t, driftCommit.IsEmpty(), "the drift write's exact commit identity must be nonempty")
		driftCommitTS := types.BuildTS(driftCommit.PhysicalTime, uint32(driftCommit.LogicalTime))
		if !assert.Eventually(t, func() bool {
			return strings.Contains(sinkErr(), "changed schema without being replaced")
		}, 90*time.Second, 500*time.Millisecond,
			"the drifted replication must reach the drift fence") {
			require.FailNow(t, "same-ID drift fence failed",
				"fence_err=%q actual_watermark=%q baseline=%q state=%q",
				sinkErr(), watermarkFor(), preDriftCheckpoint, taskState())
		}
		// The failure path persists the Failed state BEFORE it unregisters
		// the table detectors and collects the readers
		// (frontend/cdc_exector.go: updateErrMsg, then unregister, then
		// stopAllReaders with its bounded wait), so the wait needs an exact
		// SUCCESSFUL Failed read - a failed or empty SQL read must never
		// satisfy it.
		require.Eventually(t, func() bool {
			var failedState string
			readErr := db.QueryRowContext(ctx,
				"SELECT state FROM mo_catalog.mo_cdc_task WHERE task_name = 'cdc_gen_fence_task'").
				Scan(&failedState)
			return readErr == nil && failedState == cdc.CDCState_Failed
		}, 30*time.Second, 500*time.Millisecond,
			"the task must persist exactly the Failed state through a successful read before the freeze sample")
		// THE PER-KEY RETIREMENT PLUS A POSITIVELY SUCCESSFUL DRAIN, on the
		// ACTUAL runtime-owned updater. Source-backed order: table_change_
		// stream.go's cleanup removes the cached watermark BEFORE the stream's
		// Close and BEFORE the deferred runningReaders CompareAndDelete, so a
		// GetFromCache miss is evidence ONLY that this key's cached progress
		// was removed in this isolated fixture - NOT of full reader-goroutine
		// completion or of the ownership release. RemoveCachedWM also
		// DELIBERATELY CONTINUES when its internal ForceFlush fails
		// (watermark_updater.go:2433 "Continue even if flush fails"), and a
		// later drain flushes only what still sits in the update queue - it
		// cannot resurrect an update the removal already discarded. The
		// freeze sample therefore requires this exact witnessed readiness
		// sequence: (1) positive prior ownership of the same key (observed
		// above, before the drift); (2) the exact successful Failed CATALOG
		// read - by then the frontend has already set its in-memory
		// StateFailed (BEFORE the durable catalog row) and REJECTS new
		// producer callbacks, and the same permanently failed stream has
		// exited admission, so no new producer work can enter this key's
		// sequence from here on; (3) the same-key cached-progress removal
		// observed below; (4) a POSITIVELY SUCCESSFUL explicit drain on the
		// same runtime updater, required to succeed, so whatever still sits
		// in the update queue at this point is durably flushed under the
		// test's own witness. With admission exited at (2) and the queue
		// drained at (4), the post-drain durable row is final for this key
		// in this run. The executor's Failed write and the reader cleanup
		// run concurrently, so the retirement may already be visible at the
		// Failed read or complete just after it - this wait is order-agnostic,
		// needs no still-owned entrance precondition, and no sleep is used
		// anywhere. (The enqueue-to-durable write control belongs to the
		// separate guarded-progress owner test; this run has NO witness of a
		// specific pending-heartbeat enqueue event and claims none.)
		require.Eventually(t, func() bool {
			_, getErr := cdc.CDCWatermarkUpdaterFromRuntime(
				runtime.ServiceRuntime(cn.GetServiceConfig().CN.UUID)).GetFromCache(ctx, &retirementKey)
			return errors.Is(getErr, cdc.ErrNoWatermarkFound)
		}, 90*time.Second, 500*time.Millisecond,
			"the terminal reader must complete the same-key cache removal before the freeze sample")
		drainCtx, drainCancel := context.WithTimeout(ctx, 30*time.Second)
		drainErr := cdc.CDCWatermarkUpdaterFromRuntime(
			runtime.ServiceRuntime(cn.GetServiceConfig().CN.UUID)).ForceFlush(drainCtx)
		drainCancel()
		require.NoError(t, drainErr,
			"the freeze sample requires a positively successful actual drain on the runtime-owned updater")
		fenceCheckpoint := watermarkFor()
		require.NotEmpty(t, fenceCheckpoint, "the drained checkpoint at the failure moment must be readable")
		// The ACTUAL FAILED RANGE, captured by the collect hook: the frozen
		// sample must sit exactly at the rejected round's start under CDC's
		// real endpoint convention (the reader resumes FROM the last
		// acknowledged checkpoint and acknowledges the round ENDPOINT toTs),
		// and the drift row's exact commit must lie inside that round -
		// UPPER-INCLUSIVE, because the real logtail filter keeps both
		// endpoints (ts<start or ts>end are the only exclusions), so a drift
		// commit EQUAL to the rejected round's end is a valid rejected range
		// the fixture must match - in EXACTLY ONE captured interval, asserted
		// below, so no other collection can masquerade as the fenced round.
		mu.Lock()
		pairs := append([]types.TS(nil), collectPairs...)
		mu.Unlock()
		require.NotEmpty(t, pairs, "the collect hook must have observed real collection rounds")
		var rejectedFromTS, rejectedToTS types.TS
		containing := 0
		for i := 0; i+1 < len(pairs); i += 2 {
			if driftInsideCollectedRound(driftCommitTS, pairs[i], pairs[i+1]) {
				containing++
				rejectedFromTS, rejectedToTS = pairs[i], pairs[i+1]
			}
		}
		require.Equal(t, 1, containing,
			"exactly one captured round must contain the drift row's exact commit (the fenced round of the single reader): containing=%d rounds=%d task=%s",
			containing, len(pairs)/2, taskUUID)
		require.True(t, fenceTSInRange(fenceCheckpoint, rejectedFromTS, rejectedToTS, driftCommitTS),
			"the frozen sample must sit at the rejected round's start with the drift row inside the round: frozen=%q from=%s to=%s drift_commit=%s",
			fenceCheckpoint, rejectedFromTS.ToString(), rejectedToTS.ToString(), driftCommitTS.ToString())
		// The typed independent boundary, against the EXACT rejected source
		// transaction identity: the drift row's own retained commit stamp.
		// reader_v2_data_processor accepts a round ENDPOINT (toTs) as the
		// acknowledged value, so the durable watermark is a round endpoint -
		// it may stem from an empty poll and is NOT always a single
		// acknowledged transaction commit. Still, every legitimately accepted
		// round endpoint lies strictly below the drift row's commit stamp: the
		// collection is upper-INCLUSIVE (the logtail filter keeps ts==end, so
		// an endpoint EQUAL to the drift stamp has already collected the drift
		// row, and anything past it even more so) and every such round
		// necessarily hits the same generation fence - rejected, never
		// acknowledged. Only an acknowledged rejected range could ever move
		// the durable sample to or past the drift stamp, so sampling after the
		// witnessed retirement-plus-drain cannot hide an early
		// rejected-range advance.
		fenceTS, fenceParsed := parseFenceTS(fenceCheckpoint)
		require.True(t, fenceParsed && fenceTS.LT(&driftCommitTS),
			"the frozen checkpoint must stay strictly below the drift row's exact commit identity: frozen=%q drift_row_commit=%s",
			fenceCheckpoint, driftCommitTS.ToString())
		t.Logf("drift write provenance: source=explicit-txn-retained-CommitTS row=cdc_gen_src2.t(id=9,delta) task=%s single_cn_tasks=%d:%d drift_row_commit=%s rejected_round=[%s,%s] captured_rounds=%d containing=%d owned_before_drift=%s frozen_checkpoint(post_retirement_drain=%q)",
			taskUUID, cnCount, cdcTaskCount, driftCommitTS.ToString(), rejectedFromTS.ToString(), rejectedToTS.ToString(),
			len(pairs)/2, containing, ownedUpdateBeforeDrift.ToString(), fenceCheckpoint)

		// Disarm the collect hook BEFORE the replacement control starts, so
		// the control task's collections cannot append into the capture the
		// assertions above selected from.
		disarmCollect()

		// Distinct replaced-table and generated-free controls. The sink
		// target is task-created: the upstream first admission refuses a
		// pre-created target for a fresh full-snapshot task, so the control
		// exercises the generated-free creation path itself.
		require.NoError(t, execSQL(ctx, db,
			"CREATE TABLE cdc_gen_src2.gfree (id INT PRIMARY KEY, w INT)"))
		require.NoError(t, execSQL(ctx, db, "INSERT INTO cdc_gen_src2.gfree VALUES (1, 10)"))
		require.NoError(t, execSQL(ctx, db, fmt.Sprintf(
			"CREATE CDC cdc_gen_free_task '%s' 'matrixone' '%s' 'cdc_gen_src2.gfree:cdc_gen_sink2.gfree' {'Level'='table'}",
			uri, uri)))
		defer cleanupExec("drop free cdc task", "DROP CDC TASK cdc_gen_free_task")()
		discoverGeneratedCDCTask(t, ctx, db, cn.ServiceID(), "cdc_gen_free_task")
		require.Eventually(t, func() bool {
			var w int
			if err := db.QueryRowContext(ctx,
				"SELECT w FROM cdc_gen_sink2.gfree WHERE id = 1").Scan(&w); err != nil {
				return false
			}
			return w == 10
		}, 90*time.Second, 500*time.Millisecond,
			"the generated-free control must keep the ordinary replication")
		targetFreeID := func() uint64 {
			tx, txErr := db.BeginTx(ctx, nil)
			if txErr != nil {
				require.FailNow(t, "identity call begin failed", txErr.Error())
			}
			defer func() { _ = tx.Rollback() }()
			var id uint64
			require.NoError(t, tx.QueryRowContext(ctx, "CALL mo_cdc_target_identity('cdc_gen_sink2', 'gfree')").Scan(&id))
			return id
		}
		freeIDBefore := targetFreeID()
		require.NoError(t, execSQL(ctx, db, "DROP TABLE cdc_gen_sink2.gfree"))
		require.NoError(t, execSQL(ctx, db,
			"CREATE TABLE cdc_gen_sink2.gfree (id INT PRIMARY KEY, w INT)"))
		require.NotEqual(t, freeIDBefore, targetFreeID(),
			"the recreated control target must carry a distinct identity before the replacement fence")
		require.NoError(t, execSQL(ctx, db, "INSERT INTO cdc_gen_src2.gfree VALUES (2, 20)"))
		freeErr := func() string {
			var msg string
			_ = db.QueryRowContext(ctx,
				"SELECT IFNULL(w.err_msg, '') FROM mo_catalog.mo_cdc_watermark AS w JOIN mo_catalog.mo_cdc_task AS t "+
					"ON t.account_id = w.account_id AND t.task_id = w.task_id "+
					"WHERE t.task_name = 'cdc_gen_free_task'").Scan(&msg)
			return msg
		}
		require.Eventually(t, func() bool {
			return strings.Contains(freeErr(), "was replaced")
		}, 90*time.Second, 500*time.Millisecond,
			"the replaced-table control must fire the replacement fence")
		require.NotContains(t, freeErr(), "changed schema",
			"replacement and drift fences must stay distinguishable")
		t.Logf("replaced-table control: fence=%q", freeErr())
		var drifted int
		require.NoError(t, db.QueryRowContext(ctx,
			"SELECT COUNT(*) FROM cdc_gen_sink2.t WHERE id = 9 OR id > 10").Scan(&drifted))
		require.Zero(t, drifted, "no target DML for the drifted or post-marker range may land")
		finalCheckpoint := watermarkFor()
		require.Equal(t, fenceCheckpoint, finalCheckpoint,
			"the persisted checkpoint must stay at the failure sample: acknowledging the rejected range would advance it")
		t.Logf("same-ID drift fence: task_id=%d fence=%q frozen_checkpoint==failure_sample=%q pre_drift_checkpoint=%q",
			idBefore, sinkErr(), finalCheckpoint, preDriftCheckpoint)
	})
}

// TestCDCLowPrecisionGeneratedCopyAdmission proves the four low-precision
// generated payload types CopyDecodeSupported newly admits actually flow
// through the REAL guarded writable-target mapping: one source table with an
// ordinary INT PK plus STORED generated BF16/FLOAT16/FLOAT8/FLOAT4 columns,
// one pre-created ordinary writable MO target and one NoFull attached task.
// The source must have stored the four expected values, the target must copy
// the source-materialized values exactly, and the persisted watermark must
// advance strictly past the write's source commit fence.
func TestCDCLowPrecisionGeneratedCopyAdmission(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		port := int(cn.GetServiceConfig().CN.Frontend.Port)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", port))
		require.NoError(t, err)
		defer db.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
		defer cancel()
		cleanupExec := func(step, query string) func() {
			return func() {
				cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cleanupCancel()
				if _, err := db.ExecContext(cleanupCtx, query); err != nil {
					t.Errorf("cleanup %s failed: %v", step, err)
				}
			}
		}
		require.NoError(t, execSQL(ctx, db, "CREATE DATABASE cdc_lpsrc"))
		defer cleanupExec("drop lp source database", "DROP DATABASE IF EXISTS cdc_lpsrc")()
		require.NoError(t, execSQL(ctx, db, "CREATE DATABASE cdc_lpsink"))
		defer cleanupExec("drop lp sink database", "DROP DATABASE IF EXISTS cdc_lpsink")()
		require.NoError(t, execSQL(ctx, db,
			"CREATE TABLE cdc_lpsrc.lp (id INT PRIMARY KEY, a INT, "+
				"gb BF16 GENERATED ALWAYS AS (CAST(a AS BF16)) STORED, "+
				"gh FLOAT16 GENERATED ALWAYS AS (CAST(a + 1 AS FLOAT16)) STORED, "+
				"g8 FLOAT8 GENERATED ALWAYS AS (CAST(a + 2 AS FLOAT8)) STORED, "+
				"g4 FLOAT4 GENERATED ALWAYS AS (CAST(a + 3 AS FLOAT4)) STORED)"))
		require.NoError(t, execSQL(ctx, db,
			"CREATE TABLE cdc_lpsink.lp (id INT PRIMARY KEY, a INT, gb BF16, gh FLOAT16, g8 FLOAT8, g4 FLOAT4)"))
		uri := fmt.Sprintf("mysql://dump:111@127.0.0.1:%d", port)
		require.NoError(t, execSQL(ctx, db, "CREATE PITR cdc_lp_pitr FOR DATABASE cdc_lpsrc RANGE 2 'h'"))
		defer cleanupExec("drop lp pitr", "DROP PITR IF EXISTS cdc_lp_pitr")()
		require.NoError(t, execSQL(ctx, db, fmt.Sprintf(
			"CREATE CDC cdc_lp_task '%s' 'matrixone' '%s' 'cdc_lpsrc.lp:cdc_lpsink.lp' {'Level'='table', 'NoFull'='true'}",
			uri, uri)))
		defer cleanupExec("drop lp cdc task", "DROP CDC TASK cdc_lp_task")()
		require.NoError(t, execSQL(ctx, db, "INSERT INTO cdc_lpsrc.lp (id, a) VALUES (7, 1)"))
		lpFence := func() (types.TS, string) {
			ts := cn.RawService().(cnservice.Service).GetTxnClient().GetLatestCommitTS()
			require.False(t, ts.IsEmpty(), "the source-CN commit fence must be nonempty")
			return types.BuildTS(ts.PhysicalTime, uint32(ts.LogicalTime)), fmt.Sprintf("%d-%d", ts.PhysicalTime, ts.LogicalTime)
		}
		insertFenceTS, insertFenceText := lpFence()
		discoverGeneratedCDCTask(t, ctx, db, cn.ServiceID(), "cdc_lp_task")
		lpReadback := func(dbName string) (float64, float64, float64, float64, error) {
			var gb, gh, g8, g4 float64
			err := db.QueryRowContext(ctx,
				"SELECT CAST(gb AS DOUBLE), CAST(gh AS DOUBLE), CAST(g8 AS DOUBLE), CAST(g4 AS DOUBLE) FROM "+dbName+".lp WHERE id = 7").
				Scan(&gb, &gh, &g8, &g4)
			return gb, gh, g8, g4, err
		}
		srcB, srcH, src8, src4, err := lpReadback("cdc_lpsrc")
		require.NoError(t, err, "the source must expose its stored low-precision values")
		require.Equal(t, []float64{1, 2, 3, 4}, []float64{srcB, srcH, src8, src4},
			"the source must actually have stored the four expected materialized values")
		t.Logf("source-stored low-precision payloads: bf16=%v float16=%v float8=%v float4=%v", srcB, srcH, src8, src4)
		require.Eventually(t, func() bool {
			gb, gh, g8, g4, err := lpReadback("cdc_lpsink")
			if err != nil {
				return false
			}
			return gb == srcB && gh == srcH && g8 == src8 && g4 == src4
		}, 90*time.Second, 500*time.Millisecond,
			"the ordinary writable target must copy the four source-materialized low-precision values exactly")
		var sinkRows int
		require.NoError(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM cdc_lpsink.lp").Scan(&sinkRows))
		require.Positive(t, sinkRows, "a nonzero target row set must prove the admission branch")
		parseLp := func(s string) (types.TS, bool) {
			physical, logical, ok := strings.Cut(s, "-")
			if !ok || physical == "" || logical == "" {
				return types.TS{}, false
			}
			p, err := strconv.ParseInt(physical, 10, 64)
			if err != nil || p < 0 {
				return types.TS{}, false
			}
			l, err := strconv.ParseUint(logical, 10, 32)
			if err != nil {
				return types.TS{}, false
			}
			return types.BuildTS(p, uint32(l)), true
		}
		lpWatermark := func() string {
			var wm string
			if err := db.QueryRowContext(ctx,
				"SELECT w.watermark FROM mo_catalog.mo_cdc_watermark AS w JOIN mo_catalog.mo_cdc_task AS t "+
					"ON t.account_id = w.account_id AND t.task_id = w.task_id "+
					"WHERE t.task_name = 'cdc_lp_task' AND w.db_name = 'cdc_lpsrc' AND w.table_name = 'lp'").Scan(&wm); err != nil {
				return ""
			}
			return wm
		}
		var observed string
		flushGeneratedWatermarks(t, ctx, cn)
		require.Eventually(t, func() bool {
			observed = lpWatermark()
			if observed == "" {
				return false
			}
			wmTS, okW := parseLp(observed)
			return okW && wmTS.GT(&insertFenceTS)
		}, 90*time.Second, 500*time.Millisecond,
			"the persisted catalog watermark must be strictly greater than the write's source commit fence (half-open stream; the persisted watermark is the next range's start)")
		t.Logf("stage insert: source commit fence=%s persisted watermark=%s target_rows=%d", insertFenceText, observed, sinkRows)
		var copiedB, copiedH, copied8, copied4 float64
		require.NoError(t, db.QueryRowContext(ctx,
			"SELECT CAST(gb AS DOUBLE), CAST(gh AS DOUBLE), CAST(g8 AS DOUBLE), CAST(g4 AS DOUBLE) FROM cdc_lpsink.lp WHERE id = 7").
			Scan(&copiedB, &copiedH, &copied8, &copied4))
		require.Equal(t, []float64{srcB, srcH, src8, src4}, []float64{copiedB, copiedH, copied8, copied4},
			"the final target row keeps the exact copied values")
	})
}

// TestCDCMixedCaseOrdinaryNoFullAttachment proves the SHOW-routed ordinary
// admission compares the DECLARED spelling of a mixed-case column exactly: a
// NoFull task attaches to a pre-created ordinary target whose mixed-case
// names match the source's declared spelling, exact tail rows replicate, the
// untouched sentinel survives, and the persisted checkpoint strictly
// advances across the witnessed commits.
func TestCDCMixedCaseOrdinaryNoFullAttachment(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		port := int(cn.GetServiceConfig().CN.Frontend.Port)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", port))
		require.NoError(t, err)
		defer db.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
		defer cancel()
		cleanupExec := func(step, query string) func() {
			return func() {
				cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cleanupCancel()
				if _, err := db.ExecContext(cleanupCtx, query); err != nil {
					t.Errorf("cleanup %s failed: %v", step, err)
				}
			}
		}
		require.NoError(t, execSQL(ctx, db, "CREATE DATABASE cdc_mx_src"))
		defer cleanupExec("drop mx source database", "DROP DATABASE IF EXISTS cdc_mx_src")()
		require.NoError(t, execSQL(ctx, db, "CREATE DATABASE cdc_mx_sink"))
		defer cleanupExec("drop mx sink database", "DROP DATABASE IF EXISTS cdc_mx_sink")()
		require.NoError(t, execSQL(ctx, db,
			"CREATE TABLE cdc_mx_src.mx (MyId INT PRIMARY KEY, MyValue VARCHAR(32))"))
		require.NoError(t, execSQL(ctx, db,
			"CREATE TABLE cdc_mx_sink.mx (MyId INT PRIMARY KEY, MyValue VARCHAR(32))"))
		// The NoFull attach keeps the pre-created target: the seeded sentinel
		// never appears on the source and must survive untouched while the
		// tail rows replicate through the mixed-case ordinary mapping.
		require.NoError(t, execSQL(ctx, db, "INSERT INTO cdc_mx_sink.mx VALUES (901, 'sentinel')"))
		uri := fmt.Sprintf("mysql://dump:111@127.0.0.1:%d", port)
		require.NoError(t, execSQL(ctx, db, "CREATE PITR cdc_mx_pitr FOR DATABASE cdc_mx_src RANGE 2 'h'"))
		defer cleanupExec("drop mx pitr", "DROP PITR IF EXISTS cdc_mx_pitr")()
		require.NoError(t, execSQL(ctx, db, fmt.Sprintf(
			"CREATE CDC cdc_mx_task '%s' 'matrixone' '%s' 'cdc_mx_src.mx:cdc_mx_sink.mx' {'Level'='table', 'NoFull'='true'}",
			uri, uri)))
		defer cleanupExec("drop mx cdc task", "DROP CDC TASK cdc_mx_task")()
		parseMx := func(s string) (types.TS, bool) {
			physical, logical, ok := strings.Cut(s, "-")
			if !ok || physical == "" || logical == "" {
				return types.TS{}, false
			}
			p, err := strconv.ParseInt(physical, 10, 64)
			if err != nil || p < 0 {
				return types.TS{}, false
			}
			l, err := strconv.ParseUint(logical, 10, 32)
			if err != nil {
				return types.TS{}, false
			}
			return types.BuildTS(p, uint32(l)), true
		}
		mxWatermark := func() string {
			var wm string
			if err := db.QueryRowContext(ctx,
				"SELECT w.watermark FROM mo_catalog.mo_cdc_watermark AS w JOIN mo_catalog.mo_cdc_task AS t "+
					"ON t.account_id = w.account_id AND t.task_id = w.task_id "+
					"WHERE t.task_name = 'cdc_mx_task' AND w.db_name = 'cdc_mx_src' AND w.table_name = 'mx'").Scan(&wm); err != nil {
				return ""
			}
			return wm
		}
		// The persisted watermark flushes asynchronously (watermark_updater
		// runs on its own cadence), so any bare sample could belong to an
		// earlier committed range and a zero TS still parses. Following the
		// established same-CN transaction-client pattern, a NONEMPTY source
		// commit fence is captured immediately after each source write with
		// no intervening read; the persisted catalog watermark must then be
		// STRICTLY greater than that fence - the CDC stream interval is
		// half-open and the persisted watermark is the next range's start -
		// while the exact sink value is asserted first.
		mxCommitFence := func() (types.TS, string) {
			ts := cn.RawService().(cnservice.Service).GetTxnClient().GetLatestCommitTS()
			require.False(t, ts.IsEmpty(), "the source-CN commit fence must be nonempty")
			return types.BuildTS(ts.PhysicalTime, uint32(ts.LogicalTime)), fmt.Sprintf("%d-%d", ts.PhysicalTime, ts.LogicalTime)
		}
		mxPersistedPast := func(stage string, fence types.TS, fenceText string) {
			var observed string
			flushGeneratedWatermarks(t, ctx, cn)
			require.Eventually(t, func() bool {
				observed = mxWatermark()
				if observed == "" {
					return false
				}
				wmTS, okW := parseMx(observed)
				return okW && wmTS.GT(&fence)
			}, 90*time.Second, 500*time.Millisecond,
				"stage %s: the persisted catalog watermark must be strictly greater than the write's commit fence (half-open stream; the persisted watermark is the next range's start)", stage)
			t.Logf("stage %s: source commit fence=%s persisted watermark=%s", stage, fenceText, observed)
		}
		require.NoError(t, execSQL(ctx, db, "INSERT INTO cdc_mx_src.mx VALUES (7, 'mixed-case-a')"))
		insertFenceTS, insertFenceText := mxCommitFence()
		discoverGeneratedCDCTask(t, ctx, db, cn.ServiceID(), "cdc_mx_task")
		require.Eventually(t, func() bool {
			var v string
			if err := db.QueryRowContext(ctx, "SELECT MyValue FROM cdc_mx_sink.mx WHERE MyId = 7").Scan(&v); err != nil {
				return false
			}
			return v == "mixed-case-a"
		}, 90*time.Second, 500*time.Millisecond,
			"the mixed-case ordinary target must admit through the SHOW route and copy the exact row")
		mxPersistedPast("insert", insertFenceTS, insertFenceText)
		require.NoError(t, execSQL(ctx, db, "UPDATE cdc_mx_src.mx SET MyValue = 'mixed-case-b' WHERE MyId = 7"))
		updateFenceTS, updateFenceText := mxCommitFence()
		require.Eventually(t, func() bool {
			var v string
			if err := db.QueryRowContext(ctx, "SELECT MyValue FROM cdc_mx_sink.mx WHERE MyId = 7").Scan(&v); err != nil {
				return false
			}
			return v == "mixed-case-b"
		}, 90*time.Second, 500*time.Millisecond,
			"the mixed-case update must replicate exactly on the attached ordinary target")
		mxPersistedPast("update", updateFenceTS, updateFenceText)
		var sentinel string
		require.NoError(t, db.QueryRowContext(ctx, "SELECT MyValue FROM cdc_mx_sink.mx WHERE MyId = 901").Scan(&sentinel))
		require.Equal(t, "sentinel", sentinel, "the untouched seeded row must survive")
	})
}

// TestCDCSessionValueCopyAndNoFullSeedOracles closes the original review's
// value-application oracles. Two source writer sessions in different time
// zones materialize independently different stored generated values for the
// same input, and an ordinary writable target must copy exactly those
// values. On a pre-created ordinary target, an overlapping seeded row is
// upserted with exact new values, an untouched sentinel row survives intact,
// and the persisted checkpoint advances across insert, update and delete.
func TestCDCSessionValueCopyAndNoFullSeedOracles(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		port := int(cn.GetServiceConfig().CN.Frontend.Port)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", port))
		require.NoError(t, err)
		defer db.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 6*time.Minute)
		defer cancel()
		cleanupExec := func(step, query string) func() {
			return func() {
				cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cleanupCancel()
				if _, err := db.ExecContext(cleanupCtx, query); err != nil {
					t.Errorf("cleanup %s failed: %v", step, err)
				}
			}
		}
		require.NoError(t, execSQL(ctx, db, "CREATE DATABASE cdc_val_src"))
		defer cleanupExec("drop source database", "DROP DATABASE IF EXISTS cdc_val_src")()
		require.NoError(t, execSQL(ctx, db, "CREATE DATABASE cdc_val_sink"))
		defer cleanupExec("drop sink database", "DROP DATABASE IF EXISTS cdc_val_sink")()
		uri := fmt.Sprintf("mysql://dump:111@127.0.0.1:%d", port)
		require.NoError(t, execSQL(ctx, db, "CREATE PITR cdc_val_pitr FOR DATABASE cdc_val_src RANGE 2 'h'"))
		defer cleanupExec("drop pitr", "DROP PITR IF EXISTS cdc_val_pitr")()

		// ---- Session value-copy oracle ----
		require.NoError(t, execSQL(ctx, db,
			"CREATE TABLE cdc_val_src.tz (id INT PRIMARY KEY, a INT, d DATETIME GENERATED ALWAYS AS (FROM_UNIXTIME(a)) STORED)"))
		// The target column stays ordinary and writable so the source value
		// must be copied, never recomputed in the sink session.
		require.NoError(t, execSQL(ctx, db,
			"CREATE TABLE cdc_val_sink.tz (id INT PRIMARY KEY, a INT, d DATETIME)"))
		// A NoFull task starts from its creation snapshot: the writer
		// sessions insert after that point so each materialized value
		// replicates through the incremental ordinary-copy path.
		require.NoError(t, execSQL(ctx, db, fmt.Sprintf(
			"CREATE CDC cdc_val_task '%s' 'matrixone' '%s' 'cdc_val_src.tz:cdc_val_sink.tz' {'Level'='table', 'NoFull'='true'}",
			uri, uri)))
		defer cleanupExec("drop tz cdc task", "DROP CDC TASK cdc_val_task")()
		s1, err := db.Conn(ctx)
		require.NoError(t, err)
		defer func() { _ = s1.Close() }()
		_, tzErr := s1.ExecContext(ctx, "SET time_zone = '+00:00'")
		require.NoError(t, tzErr)
		_, insErr := s1.ExecContext(ctx, "INSERT INTO cdc_val_src.tz (id, a) VALUES (1, 1709236800)")
		require.NoError(t, insErr)
		s2, err := db.Conn(ctx)
		require.NoError(t, err)
		defer func() { _ = s2.Close() }()
		_, tz2Err := s2.ExecContext(ctx, "SET time_zone = '+08:00'")
		require.NoError(t, tz2Err)
		_, ins2Err := s2.ExecContext(ctx, "INSERT INTO cdc_val_src.tz (id, a) VALUES (2, 1709236800)")
		require.NoError(t, ins2Err)
		discoverGeneratedCDCTask(t, ctx, db, cn.ServiceID(), "cdc_val_task")
		var utcStored, plus8Stored string
		require.NoError(t, db.QueryRowContext(ctx, "SELECT d FROM cdc_val_src.tz WHERE id = 1").Scan(&utcStored))
		require.NoError(t, db.QueryRowContext(ctx, "SELECT d FROM cdc_val_src.tz WHERE id = 2").Scan(&plus8Stored))
		require.NotEqual(t, utcStored, plus8Stored,
			"different writer session time zones must materialize different stored generated values")
		t.Logf("session materialized values: utc=%q+08=%q", utcStored, plus8Stored)
		require.Eventually(t, func() bool {
			var c1, c2 string
			if err := db.QueryRowContext(ctx, "SELECT d FROM cdc_val_sink.tz WHERE id = 1").Scan(&c1); err != nil {
				return false
			}
			if err := db.QueryRowContext(ctx, "SELECT d FROM cdc_val_sink.tz WHERE id = 2").Scan(&c2); err != nil {
				return false
			}
			return c1 == utcStored && c2 == plus8Stored
		}, 90*time.Second, 500*time.Millisecond,
			"the writable target must copy the two session-materialized values exactly")
		_, updErr := s1.ExecContext(ctx, "UPDATE cdc_val_src.tz SET a = 1709236900 WHERE id = 1")
		require.NoError(t, updErr)
		require.Eventually(t, func() bool {
			var shifted, srcShifted string
			if err := db.QueryRowContext(ctx, "SELECT d FROM cdc_val_src.tz WHERE id = 1").Scan(&srcShifted); err != nil {
				return false
			}
			if srcShifted == utcStored {
				return false
			}
			if err := db.QueryRowContext(ctx, "SELECT d FROM cdc_val_sink.tz WHERE id = 1").Scan(&shifted); err != nil {
				return false
			}
			return shifted == srcShifted
		}, 90*time.Second, 500*time.Millisecond,
			"an incremental change must copy the new session-materialized value")

		// ---- Seeded NoFull oracle ----
		require.NoError(t, execSQL(ctx, db,
			"CREATE TABLE cdc_val_src.nf (id INT PRIMARY KEY, a INT, g INT GENERATED ALWAYS AS (a + 1) STORED)"))
		require.NoError(t, execSQL(ctx, db,
			"CREATE TABLE cdc_val_sink.nf (id INT PRIMARY KEY, a INT, g INT)"))
		// A NoFull task starts from its creation snapshot and never runs the
		// initial full phase, so the pre-created target with its seeds is
		// legal. The seeded row overlaps the upcoming source insert; the
		// sentinel never appears in the source and must survive untouched.
		require.NoError(t, execSQL(ctx, db, "INSERT INTO cdc_val_sink.nf VALUES (900, 7, 999)"))
		require.NoError(t, execSQL(ctx, db, "INSERT INTO cdc_val_sink.nf VALUES (901, 8, 1234)"))
		require.NoError(t, execSQL(ctx, db, fmt.Sprintf(
			"CREATE CDC cdc_val_nf_task '%s' 'matrixone' '%s' 'cdc_val_src.nf:cdc_val_sink.nf' {'Level'='table', 'NoFull'='true'}",
			uri, uri)))
		defer cleanupExec("drop nf cdc task", "DROP CDC TASK cdc_val_nf_task")()
		parseNf := func(s string) (types.TS, bool) {
			physical, logical, ok := strings.Cut(s, "-")
			if !ok || physical == "" || logical == "" {
				return types.TS{}, false
			}
			p, err := strconv.ParseInt(physical, 10, 64)
			if err != nil || p < 0 {
				return types.TS{}, false
			}
			l, err := strconv.ParseUint(logical, 10, 32)
			if err != nil {
				return types.TS{}, false
			}
			return types.BuildTS(p, uint32(l)), true
		}
		nfWatermark := func() string {
			var wm string
			if err := db.QueryRowContext(ctx,
				"SELECT w.watermark FROM mo_catalog.mo_cdc_watermark AS w JOIN mo_catalog.mo_cdc_task AS t "+
					"ON t.account_id = w.account_id AND t.task_id = w.task_id "+
					"WHERE t.task_name = 'cdc_val_nf_task' AND w.db_name = 'cdc_val_src' AND w.table_name = 'nf'").Scan(&wm); err != nil {
				return ""
			}
			return wm
		}
		// The persisted watermark flushes asynchronously, so bare samples can
		// reflect earlier committed ranges and zero parses; every stage below
		// captures a NONEMPTY source-CN commit fence immediately after its
		// source write (no intervening read), asserts the exact sink value,
		// and then requires the PERSISTED catalog watermark to be strictly
		// greater than that write's fence - half-open [from,to) semantics:
		// the persisted watermark is the next range's start.
		nfCommitFence := func() (types.TS, string) {
			ts := cn.RawService().(cnservice.Service).GetTxnClient().GetLatestCommitTS()
			require.False(t, ts.IsEmpty(), "the source-CN commit fence must be nonempty")
			return types.BuildTS(ts.PhysicalTime, uint32(ts.LogicalTime)), fmt.Sprintf("%d-%d", ts.PhysicalTime, ts.LogicalTime)
		}
		nfPersistedPast := func(stage string, fence types.TS, fenceText string) {
			var observed string
			flushGeneratedWatermarks(t, ctx, cn)
			require.Eventually(t, func() bool {
				observed = nfWatermark()
				if observed == "" {
					return false
				}
				wmTS, okW := parseNf(observed)
				return okW && wmTS.GT(&fence)
			}, 90*time.Second, 500*time.Millisecond,
				"stage %s: the persisted catalog watermark must be strictly greater than the write's commit fence (half-open stream; the persisted watermark is the next range's start)", stage)
			t.Logf("stage %s: source commit fence=%s persisted watermark=%s", stage, fenceText, observed)
		}
		require.NoError(t, execSQL(ctx, db, "INSERT INTO cdc_val_src.nf (id, a) VALUES (900, 9)"))
		insertFenceTS, insertFenceText := nfCommitFence()
		discoverGeneratedCDCTask(t, ctx, db, cn.ServiceID(), "cdc_val_nf_task")
		var srcGen int
		require.NoError(t, db.QueryRowContext(ctx, "SELECT g FROM cdc_val_src.nf WHERE id = 900").Scan(&srcGen))
		require.Equal(t, 10, srcGen, "the source must materialize the stored generated value")
		require.Eventually(t, func() bool {
			var a, g int
			if err := db.QueryRowContext(ctx, "SELECT a, g FROM cdc_val_sink.nf WHERE id = 900").Scan(&a, &g); err != nil {
				return false
			}
			return a == 9 && g == 10
		}, 90*time.Second, 500*time.Millisecond,
			"the insert must upsert the seeded row copying the generated value 10, replacing the stale seeded g")
		nfPersistedPast("insert", insertFenceTS, insertFenceText)
		require.NoError(t, execSQL(ctx, db, "UPDATE cdc_val_src.nf SET a = 10 WHERE id = 900"))
		updateFenceTS, updateFenceText := nfCommitFence()
		var srcGenUpd int
		require.NoError(t, db.QueryRowContext(ctx, "SELECT g FROM cdc_val_src.nf WHERE id = 900").Scan(&srcGenUpd))
		require.Equal(t, 11, srcGenUpd, "the source must recompute the stored generated value")
		require.Eventually(t, func() bool {
			var a, g int
			if err := db.QueryRowContext(ctx, "SELECT a, g FROM cdc_val_sink.nf WHERE id = 900").Scan(&a, &g); err != nil {
				return false
			}
			return a == 10 && g == 11
		}, 90*time.Second, 500*time.Millisecond, "the update must copy the recomputed generated value exactly")
		nfPersistedPast("update", updateFenceTS, updateFenceText)
		require.NoError(t, execSQL(ctx, db, "DELETE FROM cdc_val_src.nf WHERE id = 900"))
		deleteFenceTS, deleteFenceText := nfCommitFence()
		var srcGone int
		require.NoError(t, db.QueryRowContext(ctx,
			"SELECT COUNT(*) FROM cdc_val_src.nf WHERE id = 900").Scan(&srcGone))
		require.Zero(t, srcGone, "the source delete must actually remove the row before the sink is asserted")
		require.Eventually(t, func() bool {
			var n int
			if err := db.QueryRowContext(ctx,
				"SELECT COUNT(*) FROM cdc_val_sink.nf WHERE id = 900").Scan(&n); err != nil {
				return false
			}
			return n == 0
		}, 90*time.Second, 500*time.Millisecond, "the sink row must disappear after the source delete")
		nfPersistedPast("delete", deleteFenceTS, deleteFenceText)
		var sentinelA, sentinelG int
		require.NoError(t, db.QueryRowContext(ctx,
			"SELECT a, g FROM cdc_val_sink.nf WHERE id = 901").Scan(&sentinelA, &sentinelG))
		require.Equal(t, 8, sentinelA, "the untouched sentinel row must keep its seeded a")
		require.Equal(t, 1234, sentinelG, "the untouched sentinel row must keep its seeded g")
		// The per-stage persisted watermarks are already logged by
		// nfPersistedPast alongside their exact source commit fences.

		// Native negative: an ordinary source-shaped mapping attaching to a
		// same-shape GENERATED target must fail closed at admission, before
		// any write or acknowledgement.
		require.NoError(t, execSQL(ctx, db,
			"CREATE TABLE cdc_val_src.gneg (id INT PRIMARY KEY, a INT, g INT)"))
		require.NoError(t, execSQL(ctx, db,
			"CREATE TABLE cdc_val_sink.gneg (id INT PRIMARY KEY, a INT, g INT GENERATED ALWAYS AS (a + 1) STORED)"))
		require.NoError(t, execSQL(ctx, db, fmt.Sprintf(
			"CREATE CDC cdc_val_neg_task '%s' 'matrixone' '%s' 'cdc_val_src.gneg:cdc_val_sink.gneg' {'Level'='table', 'NoFull'='true'}",
			uri, uri)))
		defer cleanupExec("drop negative cdc task", "DROP CDC TASK cdc_val_neg_task")()
		require.NoError(t, execSQL(ctx, db, "INSERT INTO cdc_val_src.gneg VALUES (1, 5, 6)"))
		discoverGeneratedCDCTask(t, ctx, db, cn.ServiceID(), "cdc_val_neg_task")
		gnegErr := func() string {
			var msg string
			_ = db.QueryRowContext(ctx,
				"SELECT IFNULL(w.err_msg, '') FROM mo_catalog.mo_cdc_watermark AS w JOIN mo_catalog.mo_cdc_task AS t "+
					"ON t.account_id = w.account_id AND t.task_id = w.task_id "+
					"WHERE t.task_name = 'cdc_val_neg_task'").Scan(&msg)
			return msg
		}
		require.Eventually(t, func() bool {
			msg := gnegErr()
			return msg != "" && (strings.Contains(msg, "not supported") || strings.Contains(msg, "ordinary writable column"))
		}, 90*time.Second, 500*time.Millisecond,
			"a same-shape generated target must fail closed at admission with the generated alternatives stated")
		var negRows int
		require.NoError(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM cdc_val_sink.gneg").Scan(&negRows))
		require.Zero(t, negRows, "no row may land on a target fenced at admission")
		t.Logf("generated-target negative fence: %q", gnegErr())
	})
}

// fenceTSInRange proves the freeze sample sits exactly at the rejected
// round's start and that the rejected round covers the drift row's commit.
// parseFenceTS is the single shared physical-logical checkpoint parser used
// by the freeze-oracle bounds and the typed range witness below (the former
// in-test duplicate parsing is removed).
func parseFenceTS(s string) (types.TS, bool) {
	physical, logical, ok := strings.Cut(s, "-")
	if !ok || physical == "" || logical == "" {
		return types.TS{}, false
	}
	p, err := strconv.ParseInt(physical, 10, 64)
	if err != nil || p < 0 {
		return types.TS{}, false
	}
	l, err := strconv.ParseUint(logical, 10, 32)
	if err != nil {
		return types.TS{}, false
	}
	return types.BuildTS(p, uint32(l)), true
}

// driftInsideCollectedRound is the shared containment predicate of a real
// CDC collection round: the interval is lower-exclusive, upper-INCLUSIVE.
// The disttae logtail filter keeps both endpoints (applyTSFilterForBatch in
// pkg/vm/engine/disttae/logtailreplay/change_handle.go:4157 excludes only
// ts<start or ts>end), and table_change_stream.go uses the true transaction
// snapshot as the round's toTs with no contract that it must strictly exceed
// every contained commit - so a drift commit EQUAL to the rejected round's
// end is a valid rejected range and both witnesses below must accept it.
// The frozen/accepted checkpoint itself stays strictly BELOW the drift
// commit (from < drift), because the resume point never moves past
// unacknowledged data.
func driftInsideCollectedRound(driftCommit, from, to types.TS) bool {
	return driftCommit.GT(&from) && !driftCommit.GT(&to)
}

// fenceTSInRange proves the frozen sample sits exactly at the rejected
// round's start with the drift row inside the (upper-inclusive) round.
func fenceTSInRange(frozen string, from, to, driftCommit types.TS) bool {
	frozenTS, parsed := parseFenceTS(frozen)
	return parsed && frozenTS.Equal(&from) && driftInsideCollectedRound(driftCommit, from, to)
}

// TestCDCRejectedRangeEndpointEquality is the smallest deterministic
// equality case for the shared predicate: the real collection range is
// upper-INCLUSIVE (disttae applyTSFilterForBatch excludes only ts<start or
// ts>end), so a drift commit equal to the rejected round's end is a valid
// contained rejected range, while a commit strictly past the end is not -
// constructed directly on the shared predicate and the typed witness, with
// no reliance on any scheduler-ever-produces-equality assumption.
func TestCDCRejectedRangeEndpointEquality(t *testing.T) {
	from := types.BuildTS(100, 1)
	to := types.BuildTS(200, 1)
	frozen := from.ToString()
	require.True(t, driftInsideCollectedRound(to, from, to),
		"a commit equal to the rejected round's end is inside the upper-inclusive range")
	require.True(t, fenceTSInRange(frozen, from, to, to),
		"the typed witness must accept upper-endpoint equality as a valid rejected range")
	require.False(t, driftInsideCollectedRound(types.BuildTS(201, 1), from, to),
		"a commit strictly past the rejected end is not contained")
	require.False(t, fenceTSInRange(frozen, from, to, types.BuildTS(201, 1)),
		"the typed witness must reject a commit strictly past the end")
}

func TestCDCGeneratedCopyRepairWitnesses(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		port := int(cn.GetServiceConfig().CN.Frontend.Port)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", port))
		require.NoError(t, err)
		defer func() { _ = db.Close() }()
		ctx, cancel := context.WithTimeout(t.Context(), 9*time.Minute)
		defer cancel()
		cleanupExec := func(step, query string) func() {
			return func() {
				cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cleanupCancel()
				if _, err := db.ExecContext(cleanupCtx, query); err != nil {
					t.Errorf("cleanup %s failed: %v", step, err)
				}
			}
		}
		require.NoError(t, execSQL(ctx, db, "CREATE DATABASE cdc_rp_src"))
		defer cleanupExec("drop source database", "DROP DATABASE IF EXISTS cdc_rp_src")()
		require.NoError(t, execSQL(ctx, db, "CREATE DATABASE cdc_rp_sink"))
		defer cleanupExec("drop sink database", "DROP DATABASE IF EXISTS cdc_rp_sink")()
		require.NoError(t, execSQL(ctx, db, "CREATE PITR cdc_rp_pitr FOR DATABASE cdc_rp_src RANGE 2 'h'"))
		defer cleanupExec("drop pitr", "DROP PITR IF EXISTS cdc_rp_pitr")()
		uri := fmt.Sprintf("mysql://dump:111@127.0.0.1:%d", port)
		// Every positive checkpoint below is bound to the ACTUAL WRITE'S OWN
		// retained commit stamp from an explicit internal transaction (the
		// same in-repo pattern the fence fixture uses), never to a nonzero
		// watermark or an older heartbeat: a range endpoint acknowledged at
		// or past the write's commit must be before-or-at the write only if
		// CDC has actually durably acked that write.
		boundWrite := func(database, query string) types.TS {
			exec := cn.RawService().(cnservice.Service).GetSQLExecutor()
			wctx, wcancel := context.WithTimeout(ctx, 30*time.Second)
			defer wcancel()
			var txnOp client.TxnOperator
			wErr := exec.ExecTxn(wctx, func(txn executor.TxnExecutor) error {
				txnOp = txn.Txn()
				res, execErr := txn.Exec(query, executor.StatementOption{})
				if execErr != nil {
					return execErr
				}
				res.Close()
				return nil
			}, executor.Options{}.WithDatabase(database).WithAccountID(uint32(0)))
			require.NoError(t, wErr, "the bound write must commit through its explicit internal transaction")
			require.NotNil(t, txnOp, "the write's transaction operator must be retained after the commit")
			commitTS := txnOp.Txn().CommitTS
			require.False(t, commitTS.IsEmpty(), "the write's exact commit identity must be nonempty")
			return types.BuildTS(commitTS.PhysicalTime, uint32(commitTS.LogicalTime))
		}
		checkpointAtLeast := func(task, phase string, commitTS types.TS) {
			t.Helper()
			wm := awaitGeneratedCheckpoint(t, ctx, cn, 120*time.Second, commitTS, func(wait context.Context) (string, error) {
				var wm sql.NullString
				err := db.QueryRowContext(wait,
					"SELECT w.watermark FROM mo_catalog.mo_cdc_watermark AS w JOIN mo_catalog.mo_cdc_task AS t "+
						"ON t.account_id = w.account_id AND t.task_id = w.task_id WHERE t.task_name = ?", task).Scan(&wm)
				return wm.String, err
			})
			t.Logf("checkpoint bound: task=%s phase=%s write_commit=%s checkpoint=%q", task, phase, commitTS.ToString(), wm)
		}
		// Capture the task identity while its catalog row still exists. A
		// watermark row proves an initial pipeline effect, while the copied
		// rows and commit-bound checkpoint prove actual stream execution.
		awaitTaskReady := func(task string) string {
			t.Helper()
			id := discoverGeneratedCDCTask(t, ctx, db, cn.ServiceID(), task)
			require.NotEmpty(t, id)
			wait, cancel := context.WithTimeout(ctx, 45*time.Second)
			defer cancel()
			err := util.RetryWithInterval(wait, func() (bool, error) {
				var n int
				err := db.QueryRowContext(wait, "SELECT COUNT(*) FROM mo_catalog.mo_cdc_watermark WHERE task_id = ?", id).Scan(&n)
				return err == nil && n >= 1, err
			}, 300*time.Millisecond)
			require.NoError(t, err, "task %s (%s) must register its watermark before writes", task, id)
			return id
		}
		awaitTaskGone := func(task, id string) {
			t.Helper()
			wait, cancel := context.WithTimeout(ctx, 45*time.Second)
			defer cancel()
			err := util.RetryWithInterval(wait, func() (bool, error) {
				// Independent counts catch orphan watermarks even after the task is gone.
				var wm, taskRows int
				err := db.QueryRowContext(wait, "SELECT (SELECT COUNT(*) FROM mo_catalog.mo_cdc_watermark WHERE task_id = ?), "+
					"(SELECT COUNT(*) FROM mo_catalog.mo_cdc_task WHERE task_id = ?)", id, id).Scan(&wm, &taskRows)
				return err == nil && wm == 0 && taskRows == 0, err
			}, 300*time.Millisecond)
			require.NoError(t, err, "task %s (%s) and its watermarks must be gone", task, id)
		}
		// bestEffortDrop is the failed-path safety net: unlike cleanupExec it
		// never fails the test, so each scenario's explicit hard drop at its
		// successful end can be harmlessly re-attempted at teardown, while a
		// scenario that fails before its explicit drop still gets its task
		// dropped during unwind.
		bestEffortDrop := func(step, query string) func() {
			return func() {
				cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cleanupCancel()
				if _, err := db.ExecContext(cleanupCtx, query); err != nil {
					t.Logf("best-effort cleanup %s ignored: %v", step, err)
				}
			}
		}

		// Keep the non-UTC default on the receiving account. Changing the
		// source account's global time zone would mix time zones in the task
		// service pool and invalidate its timestamp-based ownership comparison.
		var sourceDefaultTZ string
		require.NoError(t, db.QueryRowContext(ctx, "SELECT @@GLOBAL.time_zone").Scan(&sourceDefaultTZ))
		require.NoError(t, execSQL(ctx, db, "CREATE ACCOUNT cdc_rp_tz_sink ADMIN_NAME 'admin' IDENTIFIED BY '111'"))
		defer cleanupExec("drop timestamp sink account", "DROP ACCOUNT IF EXISTS cdc_rp_tz_sink")()
		sinkDSN := fmt.Sprintf("cdc_rp_tz_sink#admin:111@tcp(127.0.0.1:%d)/", port)
		sinkURI := fmt.Sprintf("mysql://cdc_rp_tz_sink#admin:111@127.0.0.1:%d", port)
		sinkDB, sinkErr := sql.Open("mysql", sinkDSN)
		require.NoError(t, sinkErr)
		defer sinkDB.Close()
		require.NoError(t, execSQL(ctx, sinkDB, "SET GLOBAL time_zone = '+05:00'"))
		require.NoError(t, execSQL(ctx, sinkDB, "CREATE DATABASE cdc_rp_sink"))
		probeSinkDefault := func() {
			probe, probeErr := sql.Open("mysql", sinkDSN)
			require.NoError(t, probeErr)
			defer probe.Close()
			var sessionTZ string
			require.NoError(t, probe.QueryRowContext(ctx, "SELECT @@SESSION.time_zone").Scan(&sessionTZ))
			require.Equal(t, "+05:00", sessionTZ, "the sink default must reach a fresh physical connection")
		}
		probeSinkDefault()
		var sourceDefaultAfter string
		require.NoError(t, db.QueryRowContext(ctx, "SELECT @@GLOBAL.time_zone").Scan(&sourceDefaultAfter))
		require.Equal(t, sourceDefaultTZ, sourceDefaultAfter, "the sink default must not alter daemon ownership sessions")
		sourceConn, sourceConnErr := db.Conn(ctx)
		require.NoError(t, sourceConnErr)
		defer sourceConn.Close()
		sinkConn, sinkConnErr := sinkDB.Conn(ctx)
		require.NoError(t, sinkConnErr)
		defer sinkConn.Close()
		for _, conn := range []*sql.Conn{sourceConn, sinkConn} {
			_, setErr := conn.ExecContext(ctx, "SET SESSION time_zone = '+00:00'")
			require.NoError(t, setErr)
			var verifierTZ string
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT @@SESSION.time_zone").Scan(&verifierTZ))
			require.Equal(t, "+00:00", verifierTZ)
		}
		require.NoError(t, execSQL(ctx, db,
			"CREATE TABLE cdc_rp_src.tzts (id INT PRIMARY KEY, a INT, g TIMESTAMP GENERATED ALWAYS AS (FROM_UNIXTIME(a)) STORED, gfr TIMESTAMP(6) GENERATED ALWAYS AS (DATE_ADD(FROM_UNIXTIME(a), INTERVAL 123456 MICROSECOND)) STORED)"))
		require.NoError(t, execSQL(ctx, sinkDB,
			"CREATE TABLE cdc_rp_sink.tzts (id INT PRIMARY KEY, a INT, g TIMESTAMP, gfr TIMESTAMP(6))"))
		require.NoError(t, execSQL(ctx, db, fmt.Sprintf(
			"CREATE CDC cdc_rp_task_tz '%s' 'matrixone' '%s' 'cdc_rp_src.tzts:cdc_rp_sink.tzts' {'Level'='table', 'NoFull'='true'}",
			uri, sinkURI)))
		defer bestEffortDrop("drop tzts cdc task", "DROP CDC TASK cdc_rp_task_tz")()
		tzTaskID := awaitTaskReady("cdc_rp_task_tz")
		tzCommit := boundWrite("cdc_rp_src", "INSERT INTO cdc_rp_src.tzts (id, a) VALUES (1, 1709236800)")
		var srcG, expectedG, dstG string
		var srcGfr, dstGfr string
		require.NoError(t, sourceConn.QueryRowContext(ctx,
			"SELECT g, gfr FROM cdc_rp_src.tzts WHERE id = 1").Scan(&srcG, &srcGfr))
		require.Eventually(t, func() bool {
			vqErr := sinkConn.QueryRowContext(ctx, "SELECT g, gfr FROM cdc_rp_sink.tzts WHERE id = 1").Scan(&dstG, &dstGfr)
			return vqErr == nil
		}, 60*time.Second, 300*time.Millisecond, "the timestamp witness row must reach the sink")
		require.NoError(t, sourceConn.QueryRowContext(ctx,
			"SELECT FROM_UNIXTIME(a) FROM cdc_rp_src.tzts WHERE id = 1").Scan(&expectedG))
		require.Equalf(t, srcG, expectedG, "the source materialized instant must be the from_unixtime instant")
		require.Equalf(t, srcG, dstG,
			"the copied instant must equal the source instant although the sink default is +05:00: source=%q target=%q", srcG, dstG)
		require.Equalf(t, srcGfr, dstGfr,
			"the copied fractional instant must equal the source instant: source=%q target=%q", srcGfr, dstGfr)
		require.Truef(t, strings.Contains(dstGfr, ".123456"),
			"the witnessed fraction must be the nonzero supported fraction: %q", dstGfr)
		var epoch string
		require.NoError(t, sinkConn.QueryRowContext(ctx,
			"SELECT UNIX_TIMESTAMP(gfr) FROM cdc_rp_sink.tzts WHERE id = 1").Scan(&epoch))
		require.Equalf(t, "1709236800.123456", epoch,
			"the copied instant must carry the exact UTC epoch including the nonzero fraction: got=%q", epoch)
		t.Logf("timezone witness: source_global=%q default_probe=+05:00 verifiers=UTC instant=%q fractional=%q epoch=%q",
			sourceDefaultTZ, dstG, dstGfr, epoch)
		checkpointAtLeast("cdc_rp_task_tz", "tz-copy", tzCommit)
		cleanupExec("drop tzts cdc task", "DROP CDC TASK cdc_rp_task_tz")()
		awaitTaskGone("cdc_rp_task_tz", tzTaskID)

		// ---------- (2) generated VARBINARY byte-exact copy, nontrivial hex plus NULL ------
		require.NoError(t, execSQL(ctx, db,
			"CREATE TABLE cdc_rp_src.vb (id INT PRIMARY KEY, ip VARCHAR(64), g VARBINARY(16) GENERATED ALWAYS AS (INET6_ATON(ip)) STORED, UNIQUE KEY uk_ip(ip))"))
		require.NoError(t, execSQL(ctx, db,
			"CREATE TABLE cdc_rp_sink.vb (id INT PRIMARY KEY, ip VARCHAR(64), g VARBINARY(16), UNIQUE KEY uk_ip(ip))"))
		require.NoError(t, execSQL(ctx, db, "INSERT INTO cdc_rp_sink.vb (id,ip,g) VALUES (1,'1.2.3.4',NULL)"))
		require.NoError(t, execSQL(ctx, db, fmt.Sprintf(
			"CREATE CDC cdc_rp_task_vb '%s' 'matrixone' '%s' 'cdc_rp_src.vb:cdc_rp_sink.vb' {'Level'='table', 'NoFull'='true'}",
			uri, uri)))
		defer bestEffortDrop("drop vb cdc task", "DROP CDC TASK cdc_rp_task_vb")()
		vbTaskID := awaitTaskReady("cdc_rp_task_vb")
		vbCommit := boundWrite("cdc_rp_src", "INSERT INTO cdc_rp_src.vb (id, ip) VALUES (1, '1.2.3.4'), (2, NULL)")
		var srcHex, dstHex sql.NullString
		require.NoError(t, db.QueryRowContext(ctx, "SELECT HEX(g) FROM cdc_rp_src.vb WHERE id = 1").Scan(&srcHex))
		require.Eventually(t, func() bool {
			qErr := db.QueryRowContext(ctx, "SELECT HEX(g) FROM cdc_rp_sink.vb WHERE id = 1").Scan(&dstHex)
			return qErr == nil && dstHex.Valid && dstHex.String != ""
		}, 60*time.Second, 300*time.Millisecond, "the binary witness row must reach the sink with nontrivial bytes")
		require.Equalf(t, srcHex.String, dstHex.String,
			"the generated binary payload must copy byte-exactly: source=%q target=%q", srcHex.String, dstHex.String)
		var dstHex2 sql.NullString
		require.NoError(t, db.QueryRowContext(ctx, "SELECT HEX(g) FROM cdc_rp_sink.vb WHERE id = 2").Scan(&dstHex2))
		require.False(t, dstHex2.Valid, "the NULL payload must replicate as NULL")
		t.Logf("varbinary witness: hex=%q null=nil", dstHex.String)
		checkpointAtLeast("cdc_rp_task_vb", "vb-copy", vbCommit)

		// The materialized generated value is writable and the source
		// UNIQUE(ip) chooses REPLACE. A target-only key change must
		// invalidate the admitted contract even if its table ID and every
		// column signature remain unchanged. Use a distinct source value:
		// rejection must happen before any row DML, not depend on a
		// duplicate-key error from an attempted statement.
		targetID := func() uint64 {
			t.Helper()
			tx, err := db.BeginTx(ctx, nil)
			require.NoError(t, err)
			defer func() { _ = tx.Rollback() }()
			var id uint64
			require.NoError(t, tx.QueryRowContext(ctx, "CALL mo_cdc_target_identity('cdc_rp_sink', 'vb')").Scan(&id))
			require.NotZero(t, id)
			require.NoError(t, tx.Rollback())
			return id
		}
		admittedID := targetID()
		require.NoError(t, execSQL(ctx, db, "CREATE UNIQUE INDEX uk_g ON cdc_rp_sink.vb(g)"))
		require.Equal(t, admittedID, targetID(), "key DDL must preserve target identity")
		driftCommit := boundWrite("cdc_rp_src", "INSERT INTO cdc_rp_src.vb (id, ip) VALUES (3, '5.6.7.8')")
		var driftWM, driftReason string
		require.Eventually(t, func() bool {
			err := db.QueryRowContext(ctx,
				"SELECT IFNULL(w.watermark,''), IFNULL(w.err_msg,'') FROM mo_catalog.mo_cdc_watermark w JOIN mo_catalog.mo_cdc_task t ON t.account_id=w.account_id AND t.task_id=w.task_id WHERE t.task_name=?", "cdc_rp_task_vb").Scan(&driftWM, &driftReason)
			return err == nil && strings.Contains(driftReason, "changed key definition")
		}, 60*time.Second, 300*time.Millisecond, "the already-admitted mapping must reject same-ID target key drift before DML")
		checkpoint, parsed := parseFenceTS(driftWM)
		require.True(t, parsed)
		require.False(t, checkpoint.LT(&vbCommit), "the previous positive interval was acknowledged")
		require.True(t, checkpoint.LT(&driftCommit), "the incompatible interval must not be acknowledged")
		var vbRows int
		require.NoError(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM cdc_rp_sink.vb").Scan(&vbRows))
		require.Equal(t, 2, vbRows, "the rejected interval must not write any row")
		var preservedHex, preservedNull sql.NullString
		require.NoError(t, db.QueryRowContext(ctx, "SELECT HEX(g) FROM cdc_rp_sink.vb WHERE id=1").Scan(&preservedHex))
		require.NoError(t, db.QueryRowContext(ctx, "SELECT HEX(g) FROM cdc_rp_sink.vb WHERE id=2").Scan(&preservedNull))
		require.Equal(t, dstHex, preservedHex)
		require.Equal(t, dstHex2, preservedNull)
		t.Logf("same-ID key drift fenced: target=%d previous_commit=%s rejected_commit=%s watermark=%s error=%q", admittedID, vbCommit.ToString(), driftCommit.ToString(), driftWM, driftReason)
		cleanupExec("drop vb cdc task", "DROP CDC TASK cdc_rp_task_vb")()
		awaitTaskGone("cdc_rp_task_vb", vbTaskID)

		// An existing writable TIME target must receive both the materialized
		// generated value and NULL through the ordinary NoFull sink path.
		require.NoError(t, execSQL(ctx, db,
			"CREATE TABLE cdc_rp_src.gt (id INT PRIMARY KEY, a VARCHAR(25), g TIME GENERATED ALWAYS AS (TIME(a)) STORED)"))
		require.NoError(t, execSQL(ctx, db,
			"CREATE TABLE cdc_rp_sink.gt (id INT PRIMARY KEY, a VARCHAR(25), g TIME)"))
		require.NoError(t, execSQL(ctx, db, fmt.Sprintf(
			"CREATE CDC cdc_rp_task_gt '%s' 'matrixone' '%s' 'cdc_rp_src.gt:cdc_rp_sink.gt' {'Level'='table', 'NoFull'='true'}",
			uri, uri)))
		defer bestEffortDrop("drop generated time task", "DROP CDC TASK cdc_rp_task_gt")()
		gtTaskID := awaitTaskReady("cdc_rp_task_gt")
		gtCommit := boundWrite("cdc_rp_src", "INSERT INTO cdc_rp_src.gt (id, a) VALUES (1, '12:34:56'), (2, NULL)")
		readTimes := func(table string) (values [2]sql.NullString, ok bool) {
			firstErr := db.QueryRowContext(ctx, "SELECT g FROM "+table+" WHERE id = 1").Scan(&values[0])
			secondErr := db.QueryRowContext(ctx, "SELECT g FROM "+table+" WHERE id = 2").Scan(&values[1])
			return values, firstErr == nil && secondErr == nil
		}
		wantTimes := [2]sql.NullString{{String: "12:34:56", Valid: true}, {}}
		sourceTimes, sourceOK := readTimes("cdc_rp_src.gt")
		require.True(t, sourceOK)
		require.Equal(t, wantTimes, sourceTimes)
		require.Eventually(t, func() bool {
			sinkTimes, sinkOK := readTimes("cdc_rp_sink.gt")
			return sinkOK && sinkTimes == wantTimes
		}, 60*time.Second, 300*time.Millisecond, "generated TIME and NULL must reach the writable target")
		checkpointAtLeast("cdc_rp_task_gt", "generated-time-copy", gtCommit)
		cleanupExec("drop generated time task", "DROP CDC TASK cdc_rp_task_gt")()
		awaitTaskGone("cdc_rp_task_gt", gtTaskID)

		// A full task creates a matching target and omits the generated ABS
		// column from both snapshot and incremental sink DML.
		require.NoError(t, execSQL(ctx, db,
			"CREATE TABLE cdc_rp_src.ga (id INT PRIMARY KEY, a INT, g INT GENERATED ALWAYS AS (ABS(a)) STORED, INDEX idx_a(a))"))
		require.NoError(t, execSQL(ctx, db, "INSERT INTO cdc_rp_src.ga (id, a) VALUES (1, -7)"))
		require.NoError(t, execSQL(ctx, db, fmt.Sprintf(
			"CREATE CDC cdc_rp_task_ga '%s' 'matrixone' '%s' 'cdc_rp_src.ga:cdc_rp_sink.ga' {'Level'='table'}",
			uri, uri)))
		defer bestEffortDrop("drop generated abs task", "DROP CDC TASK cdc_rp_task_ga")()
		gaTaskID := awaitTaskReady("cdc_rp_task_ga")
		awaitAbs := func(operand, generated int) {
			t.Helper()
			require.Eventually(t, func() bool {
				var a, g int
				err := db.QueryRowContext(ctx, "SELECT a, g FROM cdc_rp_sink.ga WHERE id = 1").Scan(&a, &g)
				return err == nil && a == operand && g == generated
			}, 60*time.Second, 300*time.Millisecond, "the matching target must recompute ABS(%d) as %d", operand, generated)
		}
		awaitAbs(-7, 7)
		gaCommit := boundWrite("cdc_rp_src", "UPDATE cdc_rp_src.ga SET a = -12 WHERE id = 1")
		awaitAbs(-12, 12)
		checkpointAtLeast("cdc_rp_task_ga", "generated-abs-recompute", gaCommit)
		cleanupExec("drop generated abs task", "DROP CDC TASK cdc_rp_task_ga")()
		awaitTaskGone("cdc_rp_task_ga", gaTaskID)

		// ---------- (3a) a COPIED generated key keeps the ordinary ODKU semantics ------
		require.NoError(t, execSQL(ctx, db,
			"CREATE TABLE cdc_rp_src.pkw (a INT, g INT GENERATED ALWAYS AS (a*2) STORED, PRIMARY KEY (g))"))
		require.NoError(t, execSQL(ctx, db,
			"CREATE TABLE cdc_rp_sink.pkw (a INT, g INT, PRIMARY KEY (g))"))
		require.NoError(t, execSQL(ctx, db, fmt.Sprintf(
			"CREATE CDC cdc_rp_task_pkw '%s' 'matrixone' '%s' 'cdc_rp_src.pkw:cdc_rp_sink.pkw' {'Level'='table', 'NoFull'='true'}",
			uri, uri)))
		defer bestEffortDrop("drop pkw cdc task", "DROP CDC TASK cdc_rp_task_pkw")()
		pkwTaskID := awaitTaskReady("cdc_rp_task_pkw")
		pkwCommit := boundWrite("cdc_rp_src", "INSERT INTO cdc_rp_src.pkw (a) VALUES (1)")
		var wA, wG int
		require.Eventually(t, func() bool {
			qErr := db.QueryRowContext(ctx, "SELECT a, g FROM cdc_rp_sink.pkw").Scan(&wA, &wG)
			return qErr == nil
		}, 60*time.Second, 300*time.Millisecond, "the copied-key control row must reach the sink")
		require.Equalf(t, 1, wA, "the copied key target row content arrives")
		require.Equalf(t, 2, wG, "the copied key target must receive the COPIED materialized key value")
		checkpointAtLeast("cdc_rp_task_pkw", "pkw-copy", pkwCommit)
		cleanupExec("drop pkw cdc task", "DROP CDC TASK cdc_rp_task_pkw")()
		awaitTaskGone("cdc_rp_task_pkw", pkwTaskID)

		// ---------- (3b) a recomputed target primary key cannot use the
		// non-destructive ODKU contract. Reject before data or acknowledgement.
		awaitRejectedMapping := func(task string, fence types.TS, expectedReason string) {
			t.Helper()
			var wm, reason string
			require.Eventually(t, func() bool {
				err := db.QueryRowContext(ctx,
					"SELECT IFNULL(w.watermark,''), IFNULL(w.err_msg,'') FROM mo_catalog.mo_cdc_watermark w JOIN mo_catalog.mo_cdc_task t ON t.account_id=w.account_id AND t.task_id=w.task_id WHERE t.task_name=?", task).Scan(&wm, &reason)
				return err == nil && strings.Contains(reason, expectedReason)
			}, 90*time.Second, 300*time.Millisecond, "unsupported generated-target mapping must fail at guarded admission")
			if wm != "" && wm != "0-0" {
				ts, ok := parseFenceTS(wm)
				require.True(t, ok)
				require.True(t, ts.LT(&fence), "rejected mapping must not acknowledge a source write; watermark=%s commit=%s", wm, fence.ToString())
			}
			t.Logf("generated-target admission rejected: task=%s watermark=%q commit=%s error=%q", task, wm, fence.ToString(), reason)
		}
		require.NoError(t, execSQL(ctx, db,
			"CREATE TABLE cdc_rp_src.pkg (a INT, g INT GENERATED ALWAYS AS (a*2) STORED, PRIMARY KEY (g))"))
		pkgFence := boundWrite("cdc_rp_src", "INSERT INTO cdc_rp_src.pkg (a) VALUES (1)")
		require.NoError(t, execSQL(ctx, db, fmt.Sprintf(
			"CREATE CDC cdc_rp_task_pkg '%s' 'matrixone' '%s' 'cdc_rp_src.pkg:cdc_rp_sink.pkg' {'Level'='table'}",
			uri, uri)))
		defer bestEffortDrop("drop pkg cdc task", "DROP CDC TASK cdc_rp_task_pkg")()
		pkgTaskID := awaitTaskReady("cdc_rp_task_pkg")
		awaitRejectedMapping("cdc_rp_task_pkg", pkgFence, "cannot safely replay generated target primary key")
		var rows int
		require.NoError(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM cdc_rp_sink.pkg").Scan(&rows))
		require.Zero(t, rows, "task-created target must not receive snapshot rows")
		cleanupExec("drop pkg cdc task", "DROP CDC TASK cdc_rp_task_pkg")()
		awaitTaskGone("cdc_rp_task_pkg", pkgTaskID)

		// ---------- (3c) NoFull attaches to a pre-existing generated-key
		// parent. Rejection must leave the seed and both FK children intact.
		require.NoError(t, execSQL(ctx, db,
			"CREATE TABLE cdc_rp_src.pkd (a INT, v INT, g INT GENERATED ALWAYS AS (a*2) STORED, PRIMARY KEY (g))"))
		require.NoError(t, execSQL(ctx, db,
			"CREATE TABLE cdc_rp_sink.pkd (a INT, v INT, g INT GENERATED ALWAYS AS (a*2) STORED, PRIMARY KEY (g))"))
		require.NoError(t, execSQL(ctx, db, "INSERT INTO cdc_rp_sink.pkd (a, v) VALUES (1, 777)"))
		for _, child := range []struct{ name, action string }{
			{"pkd_child", "CASCADE"},
			{"pkd_restrict", "RESTRICT"},
		} {
			name := "cdc_rp_sink." + child.name
			require.NoError(t, execSQL(ctx, db, "CREATE TABLE "+name+" (id INT PRIMARY KEY, parent_g INT, FOREIGN KEY(parent_g) REFERENCES cdc_rp_sink.pkd(g) ON DELETE "+child.action+")"))
			require.NoError(t, execSQL(ctx, db, "INSERT INTO "+name+" VALUES (1,2)"))
			defer bestEffortDrop("drop generated-key child", "DROP TABLE "+name)()
		}
		require.NoError(t, execSQL(ctx, db, fmt.Sprintf(
			"CREATE CDC cdc_rp_task_pkd '%s' 'matrixone' '%s' 'cdc_rp_src.pkd:cdc_rp_sink.pkd' {'Level'='table', 'NoFull'='true'}",
			uri, uri)))
		defer bestEffortDrop("drop pkd cdc task", "DROP CDC TASK cdc_rp_task_pkd")()
		pkdTaskID := awaitTaskReady("cdc_rp_task_pkd")
		pkdFence := boundWrite("cdc_rp_src", "INSERT INTO cdc_rp_src.pkd (a, v) VALUES (1, 888)")
		awaitRejectedMapping("cdc_rp_task_pkd", pkdFence, "cannot safely replay generated target primary key")
		var seedA, seedV, seedG int
		require.NoError(t, db.QueryRowContext(ctx, "SELECT a,v,g FROM cdc_rp_sink.pkd").Scan(&seedA, &seedV, &seedG))
		require.Equal(t, []int{1, 777, 2}, []int{seedA, seedV, seedG}, "the rejected duplicate must not mutate the parent")
		require.NoError(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM cdc_rp_sink.pkd").Scan(&rows))
		require.Equal(t, 1, rows)
		for _, name := range []string{"pkd_child", "pkd_restrict"} {
			var children int
			require.NoError(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM cdc_rp_sink."+name+" WHERE parent_g=2").Scan(&children))
			require.Equal(t, 1, children, "target-only child must survive the rejected mapping")
		}
		cleanupExec("drop pkd cdc task", "DROP CDC TASK cdc_rp_task_pkd")()
		awaitTaskGone("cdc_rp_task_pkd", pkdTaskID)

		// A generated non-key column plus a secondary UNIQUE index still
		// selects REPLACE, even when the primary key is fully writable.
		// Refuse the newly enabled mapping before DML or acknowledgement.
		const replaceRejection = "cannot safely replay generated target columns with REPLACE"
		const uniqueGeneratedDef = " (id INT PRIMARY KEY,u INT,a INT,g INT GENERATED ALWAYS AS (a+1) STORED, UNIQUE KEY uk_u(u))"
		for _, table := range []string{"cdc_rp_src.ukd", "cdc_rp_sink.ukd"} {
			require.NoError(t, execSQL(ctx, db, "CREATE TABLE "+table+uniqueGeneratedDef))
		}
		require.NoError(t, execSQL(ctx, db, "INSERT INTO cdc_rp_sink.ukd (id,u,a) VALUES (1,10,777)"))
		for _, child := range []struct{ name, action string }{
			{"ukd_child", "CASCADE"},
			{"ukd_restrict", "RESTRICT"},
		} {
			name := "cdc_rp_sink." + child.name
			require.NoError(t, execSQL(ctx, db, "CREATE TABLE "+name+" (id INT PRIMARY KEY,parent_id INT,FOREIGN KEY(parent_id) REFERENCES cdc_rp_sink.ukd(id) ON DELETE "+child.action+")"))
			defer bestEffortDrop("drop unique-target child", "DROP TABLE "+name)()
			require.NoError(t, execSQL(ctx, db, "INSERT INTO "+name+" VALUES (1,1)"))
		}
		require.NoError(t, execSQL(ctx, db, fmt.Sprintf(
			"CREATE CDC cdc_rp_task_ukd '%s' 'matrixone' '%s' 'cdc_rp_src.ukd:cdc_rp_sink.ukd' {'Level'='table','NoFull'='true'}",
			uri, uri)))
		defer bestEffortDrop("drop ukd cdc task", "DROP CDC TASK cdc_rp_task_ukd")()
		ukdTaskID := awaitTaskReady("cdc_rp_task_ukd")
		ukdFence := boundWrite("cdc_rp_src", "INSERT INTO cdc_rp_src.ukd (id,u,a) VALUES (1,10,888)")
		awaitRejectedMapping("cdc_rp_task_ukd", ukdFence, replaceRejection)
		var ukdID, ukdU, ukdA, ukdG int
		require.NoError(t, db.QueryRowContext(ctx, "SELECT id,u,a,g FROM cdc_rp_sink.ukd").Scan(&ukdID, &ukdU, &ukdA, &ukdG))
		require.Equal(t, []int{1, 10, 777, 778}, []int{ukdID, ukdU, ukdA, ukdG}, "the rejected mapping must preserve the seeded parent")
		require.NoError(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM cdc_rp_sink.ukd").Scan(&rows))
		require.Equal(t, 1, rows)
		for _, name := range []string{"ukd_child", "ukd_restrict"} {
			var children int
			require.NoError(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM cdc_rp_sink."+name+" WHERE parent_id=1").Scan(&children))
			require.Equal(t, 1, children, "target-only child must survive the rejected generated non-key mapping")
		}
		cleanupExec("drop ukd cdc task", "DROP CDC TASK cdc_rp_task_ukd")()
		awaitTaskGone("cdc_rp_task_ukd", ukdTaskID)

		// Task-created full targets must enforce the same restriction before
		// writing the snapshot, even without a pre-existing FK dependency.
		require.NoError(t, execSQL(ctx, db, "CREATE TABLE cdc_rp_src.ukf"+uniqueGeneratedDef))
		ukfFence := boundWrite("cdc_rp_src", "INSERT INTO cdc_rp_src.ukf (id,u,a) VALUES (1,10,888)")
		require.NoError(t, execSQL(ctx, db, fmt.Sprintf(
			"CREATE CDC cdc_rp_task_ukf '%s' 'matrixone' '%s' 'cdc_rp_src.ukf:cdc_rp_sink.ukf' {'Level'='table'}",
			uri, uri)))
		defer bestEffortDrop("drop ukf cdc task", "DROP CDC TASK cdc_rp_task_ukf")()
		ukfTaskID := awaitTaskReady("cdc_rp_task_ukf")
		awaitRejectedMapping("cdc_rp_task_ukf", ukfFence, replaceRejection)
		require.NoError(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM cdc_rp_sink.ukf").Scan(&rows))
		require.Zero(t, rows, "the rejected full target must not receive snapshot rows")
		cleanupExec("drop ukf cdc task", "DROP CDC TASK cdc_rp_task_ukf")()
		awaitTaskGone("cdc_rp_task_ukf", ukfTaskID)

		// ---------- (4) a forward reference to a later ordinary column admits ------
		require.NoError(t, execSQL(ctx, db,
			"CREATE TABLE cdc_rp_src.fr (id INT PRIMARY KEY, g INT GENERATED ALWAYS AS (a+1) STORED, a INT)"))
		require.NoError(t, execSQL(ctx, db,
			"CREATE TABLE cdc_rp_sink.fr (id INT PRIMARY KEY, g INT GENERATED ALWAYS AS (a+1) STORED, a INT)"))
		require.NoError(t, execSQL(ctx, db, fmt.Sprintf(
			"CREATE CDC cdc_rp_task_fr '%s' 'matrixone' '%s' 'cdc_rp_src.fr:cdc_rp_sink.fr' {'Level'='table', 'NoFull'='true'}",
			uri, uri)))
		defer bestEffortDrop("drop fr cdc task", "DROP CDC TASK cdc_rp_task_fr")()
		frTaskID := awaitTaskReady("cdc_rp_task_fr")
		frCommit := boundWrite("cdc_rp_src", "INSERT INTO cdc_rp_src.fr (id, a) VALUES (1, 10)")
		var frG, frA int
		require.Eventually(t, func() bool {
			qErr := db.QueryRowContext(ctx, "SELECT g, a FROM cdc_rp_sink.fr WHERE id = 1").Scan(&frG, &frA)
			return qErr == nil
		}, 60*time.Second, 300*time.Millisecond,
			"the forward-reference mapping must admit and rewrite (previously rejected at admission)")
		require.Equalf(t, 10, frA, "the copied base column arrives")
		require.Equalf(t, 11, frG, "the target recomputes the forward-referenced generated expression")
		t.Logf("forward-reference witness: g=%d", frG)
		checkpointAtLeast("cdc_rp_task_fr", "fr-copy", frCommit)
		cleanupExec("drop fr cdc task", "DROP CDC TASK cdc_rp_task_fr")()
		awaitTaskGone("cdc_rp_task_fr", frTaskID)
	})
}

// TestCDCGeneratedValueDomainReview exercises the actual guarded NoFull CDC
// mapping, including the stored floating-point sign bit, enum ordinal domain
// and a fixed, warning-free TIME recomputation. The sink watermark must cover
// the exact source transaction, not merely an arbitrary later read.
func TestCDCGeneratedValueDomainReview(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		port := int(cn.GetServiceConfig().CN.Frontend.Port)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", port))
		require.NoError(t, err)
		defer db.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 6*time.Minute)
		defer cancel()
		cleanup := func(t *testing.T, query string) func() {
			return func() {
				cctx, ccancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer ccancel()
				_, err := db.ExecContext(cctx, query)
				require.NoError(t, err)
			}
		}
		require.NoError(t, execSQL(ctx, db, "CREATE DATABASE cdc_domain_src"))
		defer cleanup(t, "DROP DATABASE IF EXISTS cdc_domain_src")()
		require.NoError(t, execSQL(ctx, db, "CREATE DATABASE cdc_domain_sink"))
		defer cleanup(t, "DROP DATABASE IF EXISTS cdc_domain_sink")()
		require.NoError(t, execSQL(ctx, db, "CREATE PITR cdc_domain_pitr FOR DATABASE cdc_domain_src RANGE 2 'h'"))
		defer cleanup(t, "DROP PITR IF EXISTS cdc_domain_pitr")()
		uri := fmt.Sprintf("mysql://dump:111@127.0.0.1:%d", port)
		exec := cn.RawService().(cnservice.Service).GetSQLExecutor()
		for _, tc := range []struct {
			name, src, sink, values, readExpr string
			wantDifferent                     bool
		}{
			// Reuse the signed-zero task for both precision domains and the
			// strict ENUM/FK/automatic timestamp controls. Each precision is
			// mutated and acknowledged independently without extra CDC startup.
			{"samekey_floats",
				"af FLOAT, gf FLOAT GENERATED ALWAYS AS (af) STORED, ad DOUBLE, gd DOUBLE GENERATED ALWAYS AS (ad) STORED, e ENUM('red','blue') DEFAULT 'red'",
				"af FLOAT,gf FLOAT,ad DOUBLE,gd DOUBLE,e ENUM('red','blue') DEFAULT 'red'",
				"(1,0,0),(2,bit_cast(unhex('00000080') AS FLOAT),bit_cast(unhex('0000000000000080') AS DOUBLE)),(3,bit_cast(unhex('0100c07f') AS FLOAT),bit_cast(unhex('010000000000f87f') AS DOUBLE)),(4,1.25,2.5),(5,NULL,NULL)",
				"CONCAT(COALESCE(HEX(SERIAL(gf)),'NULL'),':',COALESCE(HEX(SERIAL(gd)),'NULL'))", true},
			{"float_special", "a VARBINARY(4), g FLOAT GENERATED ALWAYS AS (BIT_CAST(a AS FLOAT)) STORED", "a VARBINARY(4),g FLOAT",
				"(1,x'0000807f'),(2,x'000080ff'),(3,x'0100c07f'),(4,x'0200c07f'),(5,x'00000080'),(6,x'0000a03f'),(7,NULL)", "COALESCE(HEX(SERIAL(g)),'NULL')", true},
			{"double_special", "a VARBINARY(8), g DOUBLE GENERATED ALWAYS AS (BIT_CAST(a AS DOUBLE)) STORED", "a VARBINARY(8),g DOUBLE",
				"(1,x'000000000000f07f'),(2,x'000000000000f0ff'),(3,x'010000000000f87f'),(4,x'020000000000f87f'),(5,x'0000000000000080'),(6,x'000000000000f43f'),(7,NULL)", "COALESCE(HEX(SERIAL(g)),'NULL')", true},
			{"enumcopy", "a ENUM('red','blue'), g ENUM('red','blue') GENERATED ALWAYS AS (a) STORED", "a ENUM('red','blue'),g ENUM('red','blue')",
				"(1,'red'),(2,'blue')", "CAST(g AS CHAR)", true},
			{"enumzero", "a VARCHAR(16),g ENUM('red','0') GENERATED ALWAYS AS (a) STORED",
				"a VARCHAR(16),g ENUM('red','0')", "(1,'00'),(2,NULL),(3,'red'),(4,'0')", "COALESCE(CAST(CAST(g AS UNSIGNED) AS CHAR),'NULL')", true},
			{"enumzeroplain", "a VARCHAR(16),g ENUM('red','blue') GENERATED ALWAYS AS (a) STORED",
				"a VARCHAR(16),g ENUM('red','blue')", "(1,'0'),(2,NULL),(3,'blue')", "COALESCE(CAST(CAST(g AS UNSIGNED) AS CHAR),'NULL')", true},
			{"enumzerokey", "a VARCHAR(16),g ENUM('red','0') GENERATED ALWAYS AS (a) STORED,PRIMARY KEY(g)",
				"a VARCHAR(16),g ENUM('red','0') PRIMARY KEY", "('00'),('red'),('0')", "CAST(CAST(g AS UNSIGNED) AS CHAR)", true},
			{"fixedtime", "a INT,g TIME GENERATED ALWAYS AS (CAST('12:34:56' AS TIME)) STORED",
				"a INT,g TIME GENERATED ALWAYS AS (CAST('12:34:56' AS TIME)) STORED", "(1,1),(2,2)", "CAST(g AS CHAR)", false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				src := "cdc_domain_src." + tc.name
				sink := "cdc_domain_sink." + tc.name
				task := "cdc_domain_" + tc.name
				columnPrefix, insertCols, order := "id INT PRIMARY KEY,", "(id,a)", "id"
				if tc.name == "enumzerokey" {
					columnPrefix, insertCols, order = "", "(a)", "CAST(g AS UNSIGNED)"
				}
				srcCols, sinkCols := tc.src, tc.sink
				sameKey := tc.name == "samekey_floats"
				if sameKey {
					insertCols = "(id,af,ad)"
					srcCols += ", stamp TIMESTAMP DEFAULT '2000-01-01 00:00:00'"
					sinkCols += ", stamp TIMESTAMP DEFAULT '2000-01-01 00:00:00' ON UPDATE CURRENT_TIMESTAMP"
				}
				require.NoError(t, execSQL(ctx, db, "CREATE TABLE "+src+" ("+columnPrefix+srcCols+")"))
				require.NoError(t, execSQL(ctx, db, "CREATE TABLE "+sink+" ("+columnPrefix+sinkCols+")"))
				if tc.name == "enumzero" || tc.name == "enumzeroplain" {
					var sqlMode string
					require.NoError(t, db.QueryRowContext(ctx, "SELECT @@GLOBAL.sql_mode").Scan(&sqlMode))
					require.True(t, strings.Contains(sqlMode, "STRICT_TRANS_TABLES") || strings.Contains(sqlMode, "STRICT_ALL_TABLES"), "the sink must inherit strict mode: %s", sqlMode)
					require.Error(t, execSQL(ctx, db, "INSERT INTO "+sink+" (id,a,g) VALUES (99,'0',0)"), "a bare integer zero must not pass strict ENUM assignment")
				}
				require.NoError(t, execSQL(ctx, db, fmt.Sprintf("CREATE CDC %s '%s' 'matrixone' '%s' '%s:%s' {'Level'='table','NoFull'='true'}", task, uri, uri, src, sink)))
				defer cleanup(t, "DROP CDC TASK "+task)()
				discoverGeneratedCDCTask(t, ctx, db, cn.ServiceID(), task)
				watermark := func(wait context.Context) (string, error) {
					var v string
					err := db.QueryRowContext(wait, "SELECT w.watermark FROM mo_catalog.mo_cdc_watermark w JOIN mo_catalog.mo_cdc_task t ON t.account_id=w.account_id AND t.task_id=w.task_id WHERE t.task_name=? AND w.db_name='cdc_domain_src' AND w.table_name=?", task, tc.name).Scan(&v)
					return v, err
				}
				require.Eventually(t, func() bool {
					wm, err := watermark(ctx)
					return err == nil && wm != ""
				}, 45*time.Second, 300*time.Millisecond)
				writeFence := func(statement string) types.TS {
					var txnOp client.TxnOperator
					require.NoError(t, exec.ExecTxn(ctx, func(txn executor.TxnExecutor) error {
						txnOp = txn.Txn()
						result, err := txn.Exec(statement, executor.StatementOption{})
						if err == nil {
							result.Close()
						}
						return err
					}, executor.Options{}.WithAccountID(uint32(0))))
					require.NotNil(t, txnOp)
					commit := txnOp.Txn().CommitTS
					require.False(t, commit.IsEmpty())
					return types.BuildTS(commit.PhysicalTime, uint32(commit.LogicalTime))
				}
				fence := writeFence("INSERT INTO " + src + " " + insertCols + " VALUES " + tc.values)
				read := func(table string) ([]string, error) {
					rows, err := db.QueryContext(ctx, "SELECT "+tc.readExpr+" FROM "+table+" ORDER BY "+order)
					if err != nil {
						return nil, err
					}
					defer rows.Close()
					var out []string
					for rows.Next() {
						var v string
						if err = rows.Scan(&v); err != nil {
							return nil, err
						}
						out = append(out, v)
					}
					return out, rows.Err()
				}
				want, err := read(src)
				require.NoError(t, err)
				require.GreaterOrEqual(t, len(want), 2)
				if tc.wantDifferent {
					require.NotEqual(t, want[0], want[1], "source controls must actually distinguish the value domains")
				}
				if tc.name == "enumcopy" {
					require.Equal(t, []string{"red", "blue"}, want)
				}
				if tc.name == "float_special" || tc.name == "double_special" {
					require.Len(t, want, 7)
					require.NotEqual(t, want[2], want[3], "the source must preserve distinct NaN payloads")
					require.Equal(t, "NULL", want[6])
				}
				if tc.name == "enumzero" {
					require.Equal(t, []string{"0", "NULL", "1", "2"}, want)
				}
				if tc.name == "enumzeroplain" {
					require.Equal(t, []string{"0", "NULL", "2"}, want)
				}
				if tc.name == "enumzerokey" {
					require.Equal(t, []string{"0", "1", "2"}, want)
				}
				if tc.name == "fixedtime" {
					require.Equal(t, []string{"12:34:56", "12:34:56"}, want)
				}
				require.Eventually(t, func() bool { got, err := read(sink); return err == nil && reflect.DeepEqual(want, got) }, 90*time.Second, 300*time.Millisecond, "target must preserve the source stored values %v", want)
				awaitFence := func(fence types.TS) {
					t.Helper()
					awaitGeneratedCheckpoint(t, ctx, cn, 90*time.Second, fence, watermark)
				}
				awaitFence(fence)
				if sameKey {
					child := sink + "_child"
					require.NoError(t, execSQL(ctx, db, "CREATE TABLE "+child+" (id INT PRIMARY KEY, pid INT, FOREIGN KEY(pid) REFERENCES "+sink+"(id) ON DELETE CASCADE)"))
					defer cleanup(t, "DROP TABLE "+child)()
					require.NoError(t, execSQL(ctx, db, "INSERT INTO "+child+" VALUES (1,1),(2,2),(3,3)"))
					// Force the strict ENUM-zero donor route for the next
					// same-key physical update without relaxing SQL mode.
					var sqlMode string
					require.NoError(t, db.QueryRowContext(ctx, "SELECT @@GLOBAL.sql_mode").Scan(&sqlMode))
					require.True(t, strings.Contains(sqlMode, "STRICT_TRANS_TABLES") || strings.Contains(sqlMode, "STRICT_ALL_TABLES"))
					awaitFence(writeFence("UPDATE IGNORE " + src + " SET e=0 WHERE id=1"))
					var ordinal int
					require.NoError(t, db.QueryRowContext(ctx, "SELECT CAST(e AS UNSIGNED) FROM "+sink+" WHERE id=1").Scan(&ordinal))
					require.Zero(t, ordinal)

					// Split the paired representation into its independent
					// FLOAT and DOUBLE witnesses. Mutate one type per round,
					// and check both domains at that round's commit fence.
					parts := func(values []string, idx int) []string {
						out := make([]string, len(values))
						for i, v := range values {
							columns := strings.Split(v, ":")
							require.Len(t, columns, 2)
							out[i] = columns[idx]
						}
						return out
					}
					for idx, domain := range []struct{ col, zero, nan, typ string }{
						{"af", "00000080", "0200c07f", "FLOAT"},
						{"ad", "0000000000000080", "020000000000f87f", "DOUBLE"},
					} {
						writeFence("UPDATE " + src + " SET " + domain.col + "=bit_cast(unhex('" + domain.zero + "') AS " + domain.typ + ") WHERE id=1")
						writeFence("UPDATE " + src + " SET " + domain.col + "=0 WHERE id=2")
						updateFence := writeFence("UPDATE " + src + " SET " + domain.col + "=bit_cast(unhex('" + domain.nan + "') AS " + domain.typ + ") WHERE id=3")
						after, err := read(src)
						require.NoError(t, err)
						beforeBits, afterBits := parts(want, idx), parts(after, idx)
						require.Equal(t, beforeBits[1], afterBits[0], "source +0 must change to -0")
						require.Equal(t, beforeBits[0], afterBits[1], "source -0 must change to +0")
						require.NotEqual(t, beforeBits[2], afterBits[2], "source NaN payload must change")
						require.Equal(t, beforeBits[3:], afterBits[3:], "finite and NULL controls remain unchanged")
						require.Equal(t, parts(want, 1-idx), parts(after, 1-idx), "the other precision remains unchanged")
						awaitFence(updateFence)
						got, err := read(sink)
						require.NoError(t, err)
						require.Equal(t, after, got, "acknowledged same-key writes must preserve exact source bits")
						var exact, children int
						require.NoError(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+sink+" WHERE SERIAL(af) <=> SERIAL(gf) AND SERIAL(ad) <=> SERIAL(gd) AND stamp='2000-01-01 00:00:00'").Scan(&exact))
						require.Equal(t, len(after), exact, "base and copied generated values must agree without refreshing destination ON UPDATE")
						require.NoError(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+child).Scan(&children))
						require.Equal(t, 3, children, "a physical correction must not delete/reinsert the parent")
						require.NoError(t, db.QueryRowContext(ctx, "SELECT CAST(e AS UNSIGNED) FROM "+sink+" WHERE id=1").Scan(&ordinal))
						require.Zero(t, ordinal, "typed ENUM zero survives corrective UPDATE while strict mode remains enabled")
						want = after
					}
					// A real generated-copy batch at the review's work-count
					// boundary: one insert/replay range of 256 rows. Exercise
					// the bounded batched CASE update, not just SQL shape.
					insertFence := writeFence("INSERT INTO " + src + " (id,af,ad) SELECT result,0,0 FROM generate_series(100,355) g")
					awaitFence(insertFence)
					updateFence := writeFence("UPDATE " + src + " SET af=bit_cast(unhex('00000080') AS FLOAT), ad=bit_cast(unhex('0000000000000080') AS DOUBLE) WHERE id BETWEEN 100 AND 355")
					awaitFence(updateFence)
					for _, table := range []string{src, sink} {
						var exact int
						require.NoError(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table+" WHERE id BETWEEN 100 AND 355 AND SERIAL(gf) <=> SERIAL(bit_cast(unhex('00000080') AS FLOAT)) AND SERIAL(gd) <=> SERIAL(bit_cast(unhex('0000000000000080') AS DOUBLE)) AND SERIAL(af) <=> SERIAL(gf) AND SERIAL(ad) <=> SERIAL(gd) AND stamp='2000-01-01 00:00:00'").Scan(&exact))
						require.Equal(t, 256, exact, "every acknowledged batched row preserves both exact float images")
					}
					// A later ordinary value must not be overwritten by an
					// earlier sensitive correction for the same primary key.
					writeFence("UPDATE " + src + " SET af=0 WHERE id=1")
					lastFence := writeFence("UPDATE " + src + " SET af=1.5 WHERE id=1")
					awaitFence(lastFence)
					after, err := read(src)
					require.NoError(t, err)
					got, err := read(sink)
					require.NoError(t, err)
					require.Equal(t, after, got, "later same-key ordinary value wins over any earlier float correction")
				}
				if tc.name == "enumzerokey" {
					// The numeric zero predicate must delete just the error
					// ordinal on the sink, never the declared label '0'.
					deleteFence := writeFence("DELETE FROM " + src + " WHERE CAST(g AS UNSIGNED)=0")
					require.Eventually(t, func() bool { got, err := read(sink); return err == nil && reflect.DeepEqual([]string{"1", "2"}, got) }, 90*time.Second, 300*time.Millisecond)
					awaitFence(deleteFence)
				}
			})
		}
	})
}
