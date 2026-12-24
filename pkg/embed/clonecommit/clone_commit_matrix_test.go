// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Keep the mutation matrix in a separate test binary so its 56 scenarios
// don't share the race-test timeout with the rest of pkg/embed.
package clonecommit

import (
	"context"
	"database/sql"
	"fmt"
	"math/rand"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMain(m *testing.M) {
	code := m.Run()
	if err := embed.CloseBaseClusterTests(); err != nil {
		fmt.Fprintln(os.Stderr, "close embedded SQL fixture:", err)
		code = 1
	}
	os.Exit(code)
}

// Small functional sequences exercise clone publication and ordinary DML in
// the same transaction. The oracle is an independent row model, not another
// clone or an aggregate that could miss a resurrected/deleted pair of rows.
// All scenarios reuse the existing cluster; none changes global thresholds.
func TestCloneCommitMutationMatrixAcrossCNs(t *testing.T) {
	embed.RunBaseClusterTests(t, func(cluster embed.Cluster) {
		var services [2]cnservice.Service
		var dbs [2]*sql.DB
		for i := range services {
			cn, err := cluster.GetCNService(i)
			require.NoError(t, err)
			services[i] = cn.RawService().(cnservice.Service)
			dbs[i], err = sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
			require.NoError(t, err)
			defer dbs[i].Close()
		}
		for _, representation := range []string{"inline", "unflushed_delete", "persisted_delete"} {
			for _, surface := range []string{"table_clone", "table_branch", "database_clone", "database_branch"} {
				for _, indexed := range []bool{false, true} {
					for writerCN, profile := range []struct {
						seed       int64
						forceSpill bool
					}{{seed: 19}, {seed: 71, forceSpill: true}} {
						name := fmt.Sprintf("%s/%s/index=%t/seed=%d/spill=%t", representation, surface, indexed, profile.seed, profile.forceSpill)
						t.Run(name, func(t *testing.T) {
							testCloneCommitMutationScenario(t, services, dbs, writerCN, cloneMutationScenario{
								representation: representation, surface: surface, indexed: indexed, rollbackThenCommit: true,
								seed: profile.seed, forceSpill: profile.forceSpill,
							})
						})
					}
				}
			}
		}
		// Failure after final spill must roll back metadata, ordinary DML and
		// every logical clone together, including their secondary indexes.
		for _, surface := range []string{"table_clone", "table_branch", "database_clone", "database_branch"} {
			t.Run("commit_failure/"+surface, func(t *testing.T) {
				testCloneCommitMutationScenario(t, services, dbs, 0, cloneMutationScenario{
					representation: "unflushed_delete", surface: surface,
					indexed: true, seed: 19, failCommit: true,
				})
			})
		}
		// More than one wave of independent table/index writers must publish
		// together. All tables also share source object RowIDs, so table-ID
		// isolation remains essential when retiring and ordering their deletes.
		for _, surface := range []string{"database_clone", "database_branch"} {
			t.Run("many_tables/"+surface, func(t *testing.T) {
				testCloneCommitMutationScenario(t, services, dbs, 1, cloneMutationScenario{
					representation: "unflushed_delete", surface: surface, indexed: true,
					seed: 19, additionalTables: 20, forceCommitSpill: true,
				})
			})
		}
	})
}

const cloneMatrixSrcDB, cloneMatrixDstDB = "clone_commit_matrix_src", "clone_commit_matrix_dst"

type cloneMutationScenario struct {
	representation     string
	surface            string
	indexed            bool
	rollbackThenCommit bool
	seed               int64
	forceSpill         bool
	failCommit         bool
	additionalTables   int
	forceCommitSpill   bool
}

func testCloneCommitMutationScenario(t *testing.T, services [2]cnservice.Service, dbs [2]*sql.DB, writerCN int, scenario cloneMutationScenario) {
	t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	ctx, cancel := context.WithDeadline(t.Context(), deadline)
	defer cancel()
	writer, err := dbs[writerCN].Conn(ctx)
	require.NoError(t, err)
	defer writer.Close()
	defer func() {
		// DROP of a database with many indexed tables can consume a full
		// cleanup budget. Always attempt the source with a live context.
		for _, db := range []string{cloneMatrixDstDB, cloneMatrixSrcDB} {
			cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
			_, err := dbs[writerCN].ExecContext(cleanup, "drop database if exists "+db)
			stop()
			assert.NoError(t, err, db)
		}
		// The next scenario may recreate these names on the other CN.
		dropped := services[writerCN].GetTxnClient().GetLatestCommitTS()
		cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
		defer stop()
		applied, err := services[1-writerCN].GetTxnClient().WaitLogTailAppliedAt(cleanup, dropped)
		if assert.NoError(t, err) {
			assert.True(t, dropped.Less(applied))
		}
	}()
	exec := cloneMutationExec(t, ctx, writer)
	exec("set session transaction_isolation='READ-COMMITTED'")
	exec("create database " + cloneMatrixSrcDB)
	columns := "id int primary key, a int"
	if scenario.indexed {
		columns += ", key idx_a(a)"
	}
	src := cloneMatrixSrcDB + ".src"
	exec("create table " + src + "(" + columns + ")")
	initial := map[int]int{}
	for first := 1; first <= 16; first += 8 {
		values := make([]string, 0, 8)
		for id := first; id < first+8; id++ {
			initial[id] = id * 11
			values = append(values, fmt.Sprintf("(%d,%d)", id, initial[id]))
		}
		exec("insert into " + src + " values " + strings.Join(values, ","))
		if scenario.representation != "inline" {
			exec("select mo_ctl('dn','flush','" + src + "')")
		}
	}
	exec("delete from " + src + " where id in (2,10)")
	delete(initial, 2)
	delete(initial, 10)
	exec("insert into " + src + " values (17,187),(18,198)")
	initial[17], initial[18] = 187, 198
	if scenario.representation == "persisted_delete" {
		exec("select mo_ctl('dn','flush','" + src + "')")
	}
	exec("create table " + cloneMatrixSrcDB + ".peer clone " + src)
	exec("create table " + cloneMatrixSrcDB + ".control(" + columns + ")")
	exec("insert into " + cloneMatrixSrcDB + ".control select * from " + src)
	extraNames := make([]string, scenario.additionalTables)
	for i := range extraNames {
		extraNames[i] = fmt.Sprintf("extra_%d", i)
		exec("create table " + cloneMatrixSrcDB + "." + extraNames[i] + " clone " + src)
	}
	if !strings.HasPrefix(scenario.surface, "database_") {
		exec("create database " + cloneMatrixDstDB)
	}
	// Charge setup to each scenario, but never charge a sibling transaction.
	fixture := cloneMutationFixture{
		txnBudget: time.Until(deadline),
		services:  services, dbs: dbs, writerCN: writerCN, writer: writer,
		scenario: scenario, initial: initial, extraNames: extraNames,
	}
	if scenario.forceCommitSpill {
		// A failed commit verifies all source rows and the absence of destination
		// tables on both CNs. Reuse that fixture for the successful commit.
		if t.Run("fail=true", func(t *testing.T) {
			failed := fixture
			failed.scenario.failCommit = true
			failed.run(t, true)
		}) {
			t.Run("fail=false", func(t *testing.T) { fixture.run(t, false) })
		}
		return
	}
	if !scenario.rollbackThenCommit {
		fixture.run(t, scenario.failCommit)
		return
	}
	// Run rollback first so the commit can reuse the verified source rows.
	// A commit-only selection starts with the same freshly built fixture.
	if t.Run("rollback=true", func(t *testing.T) { fixture.run(t, true) }) {
		t.Run("rollback=false", func(t *testing.T) { fixture.run(t, false) })
	}
}

type cloneMutationFixture struct {
	txnBudget  time.Duration
	services   [2]cnservice.Service
	dbs        [2]*sql.DB
	writerCN   int
	writer     *sql.Conn
	scenario   cloneMutationScenario
	initial    map[int]int
	extraNames []string
}

func cloneMutationExec(t *testing.T, ctx context.Context, writer *sql.Conn) func(string) {
	return func(statement string) {
		t.Helper()
		_, err := writer.ExecContext(ctx, statement)
		require.NoError(t, err, statement)
	}
}

func (f cloneMutationFixture) run(t *testing.T, rollback bool) {
	t.Helper()
	scenario, writer := f.scenario, f.writer
	initial, extraNames := f.initial, f.extraNames
	surface, indexed, seed := scenario.surface, scenario.indexed, scenario.seed
	src := cloneMatrixSrcDB + ".src"
	isDatabase := strings.HasPrefix(surface, "database_")
	copyTable := cloneMatrixDstDB + ".copy_t"
	if isDatabase {
		copyTable = cloneMatrixDstDB + ".src"
	}
	ctx, cancel := context.WithTimeout(t.Context(), f.txnBudget)
	defer cancel()
	exec := cloneMutationExec(t, ctx, writer)
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
		defer stop()
		_, err := writer.ExecContext(cleanup, "rollback")
		assert.NoError(t, err)
	}()
	check := func(conn *sql.Conn, table string, model map[int]int) {
		t.Helper()
		queries := []string{"select id,a from " + table + " order by id"}
		if indexed {
			queries = append(queries, "select id,a from "+table+" force index(idx_a) where a between -1000000 and 1000000 order by id")
		}
		for _, query := range queries {
			func() {
				rows, err := conn.QueryContext(ctx, query)
				require.NoError(t, err, query)
				defer rows.Close()
				got := make([][2]int, 0)
				for rows.Next() {
					var row [2]int
					require.NoError(t, rows.Scan(&row[0], &row[1]))
					got = append(got, row)
				}
				require.NoError(t, rows.Err())
				require.Equal(t, cloneModelRows(model), got, query)
			}()
		}
	}
	visibleAt := f.services[f.writerCN].GetTxnClient().GetLatestCommitTS()
	exec("begin")
	switch surface {
	case "table_clone":
		exec("create table " + copyTable + " clone " + src)
	case "table_branch":
		exec("data branch create table " + copyTable + " from " + src)
	case "database_clone":
		exec("create database " + cloneMatrixDstDB + " clone " + cloneMatrixSrcDB)
	case "database_branch":
		exec("data branch create database " + cloneMatrixDstDB + " from " + cloneMatrixSrcDB)
	}
	models := make([]map[int]int, 1, 2+len(extraNames))
	models[0] = cloneModelCopy(initial)
	tables := make([]string, 2, 2+len(extraNames))
	tables[0], tables[1] = copyTable, cloneMatrixDstDB+".chain"
	mutate := func(target int, suffix string, change func(map[int]int)) {
		t.Helper()
		func() {
			// Exercise mid-transaction workspace spilling without megabytes of
			// padding. The hook is scoped to DML and removed before any assertion,
			// clone DDL, final commit or rollback. Fixture access is serialized.
			if scenario.forceSpill {
				if fault.Enable() {
					defer fault.Disable()
				}
				remove, err := objectio.SimpleInject(objectio.FJ_CNWorkspaceForceFlush)
				require.NoError(t, err)
				defer remove()
			}
			exec(fmt.Sprintf(suffix, tables[target]))
			if target == 0 {
				exec(fmt.Sprintf(suffix, cloneMatrixSrcDB+".control"))
			}
		}()
		change(models[target])
		check(writer, tables[target], models[target])
	}
	mutate(0, "delete from %s where id=3", func(m map[int]int) { delete(m, 3) })
	// First rewrite leaves an inherited delete in the other object.
	check(writer, src, initial)
	check(writer, cloneMatrixSrcDB+".peer", initial)
	exec("create table " + tables[1] + " clone " + tables[0])
	models = append(models, cloneModelCopy(models[0]))
	mutate(1, "delete from %s where id=4", func(m map[int]int) { delete(m, 4) })
	mutate(0, "insert into %s values(2,2222)", func(m map[int]int) { m[2] = 2222 })
	mutate(0, "update %s set id=104,a=-44 where id=4", func(m map[int]int) { delete(m, 4); m[104] = -44 })
	for i, name := range extraNames {
		tables = append(tables, cloneMatrixDstDB+"."+name)
		models = append(models, cloneModelCopy(initial))
		target := len(tables) - 1
		id := 3 + i%6
		mutate(target, fmt.Sprintf("delete from %%s where id=%d", id), func(m map[int]int) { delete(m, id) })
		mutate(target, fmt.Sprintf("insert into %%s values(%d,%d)", 3000+i, -3000-i), func(m map[int]int) { m[3000+i] = -3000 - i })
	}
	// In the short two-table matrix, run each mutation kind on both the
	// original clone and its child. Keep the seeded first round and mirror
	// its targets in the second. Dedicated failure and multi-table cases
	// and the full suite retain the original 24-step random walk.
	rng := rand.New(rand.NewSource(seed))
	const kinds = 4 // delete, insert, value update, primary key update
	steps := 24
	paired := testing.Short() && scenario.rollbackThenCommit && len(tables) == 2
	var firstTargets [kinds]int
	if paired {
		steps = 2 * kinds
	}
	for step := 0; step < steps; step++ {
		target := rng.Intn(len(tables))
		if step < kinds {
			firstTargets[step] = target
		} else if paired {
			target = 1 - firstTargets[step-kinds]
		}
		rows := cloneModelRows(models[target])
		id := rows[rng.Intn(len(rows))][0]
		value := rng.Intn(2001) - 1000
		switch step % kinds {
		case 0:
			mutate(target, fmt.Sprintf("delete from %%s where id=%d", id), func(m map[int]int) { delete(m, id) })
		case 1:
			id = 1000 + step
			mutate(target, fmt.Sprintf("insert into %%s values(%d,%d)", id, value), func(m map[int]int) { m[id] = value })
		case 2:
			mutate(target, fmt.Sprintf("update %%s set a=%d where id=%d", value, id), func(m map[int]int) { m[id] = value })
		case 3:
			newID := 2000 + step
			mutate(target, fmt.Sprintf("update %%s set id=%d where id=%d", newID, id), func(m map[int]int) { m[newID] = m[id]; delete(m, id) })
		}
	}
	commit := func() {
		t.Helper()
		if scenario.failCommit || scenario.forceCommitSpill {
			if fault.Enable() {
				defer fault.Disable()
			}
			removeSpill, err := objectio.SimpleInject(objectio.FJ_CNWorkspaceForceFlush)
			require.NoError(t, err)
			defer removeSpill()
			if scenario.failCommit {
				removeFailure, err := objectio.SimpleInject(objectio.FJ_CNCommitAfterWorkspaceDumpFailed)
				require.NoError(t, err)
				defer removeFailure()
			}
		}
		_, err := writer.ExecContext(ctx, "commit")
		if scenario.failCommit {
			require.ErrorContains(t, err, "injected commit failure after workspace dump")
		} else {
			require.NoError(t, err)
		}
	}
	checkWrites := func(conn *sql.Conn) {
		t.Helper()
		check(conn, cloneMatrixSrcDB+".control", models[0])
		for i, table := range tables {
			check(conn, table, models[i])
		}
	}
	if rollback {
		// After rollback these writes are no longer observable on either CN.
		checkWrites(writer)
	}
	if scenario.failCommit {
		commit()
		exec("rollback")
	} else if rollback {
		exec("rollback")
	} else {
		commit()
		visibleAt = f.services[f.writerCN].GetTxnClient().GetLatestCommitTS()
	}
	for cn, db := range f.dbs {
		applied, err := f.services[cn].GetTxnClient().WaitLogTailAppliedAt(ctx, visibleAt)
		require.NoError(t, err)
		require.True(t, visibleAt.Less(applied))
		func() {
			reader, err := db.Conn(ctx)
			require.NoError(t, err)
			defer reader.Close()
			check(reader, src, initial)
			check(reader, cloneMatrixSrcDB+".peer", initial)
			for _, name := range extraNames {
				check(reader, cloneMatrixSrcDB+"."+name, initial)
			}
			if rollback {
				check(reader, cloneMatrixSrcDB+".control", initial)
				var names string
				require.NoError(t, reader.QueryRowContext(ctx, "select ifnull(group_concat(relname order by relname),'') from mo_catalog.mo_tables where account_id=0 and reldatabase=?", cloneMatrixDstDB).Scan(&names))
				require.Empty(t, names, "rollback must remove every destination table")
				return
			}
			checkWrites(reader)
			if isDatabase {
				check(reader, cloneMatrixDstDB+".peer", initial)
				check(reader, cloneMatrixDstDB+".control", initial)
			}
		}()
	}
}

func cloneModelCopy(source map[int]int) map[int]int {
	copy := make(map[int]int, len(source))
	for id, value := range source {
		copy[id] = value
	}
	return copy
}

func cloneModelRows(model map[int]int) [][2]int {
	rows := make([][2]int, 0, len(model))
	for id, value := range model {
		rows = append(rows, [2]int{id, value})
	}
	slices.SortFunc(rows, func(a, b [2]int) int { return a[0] - b[0] })
	return rows
}
