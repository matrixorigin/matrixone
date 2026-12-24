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

package embed

import (
	"context"
	"database/sql"
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Small functional sequences exercise clone publication and ordinary DML in
// the same transaction. The oracle is an independent row model, not another
// clone or an aggregate that could miss a resurrected/deleted pair of rows.
// All scenarios reuse the existing cluster; none changes global thresholds.
func TestCloneCommitMutationTableCloneAcrossCNs(t *testing.T) {
	testCloneCommitMutationMatrixAcrossCNs(t, "table_clone")
}

func TestCloneCommitMutationTableBranchAcrossCNs(t *testing.T) {
	testCloneCommitMutationMatrixAcrossCNs(t, "table_branch")
}

func TestCloneCommitMutationDatabaseCloneAcrossCNs(t *testing.T) {
	testCloneCommitMutationMatrixAcrossCNs(t, "database_clone")
}

func TestCloneCommitMutationDatabaseBranchAcrossCNs(t *testing.T) {
	testCloneCommitMutationMatrixAcrossCNs(t, "database_branch")
}

func testCloneCommitMutationMatrixAcrossCNs(t *testing.T, surface string) {
	RunBaseClusterTests(t, func(cluster Cluster) {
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
		// Keep representation and surface exhaustive. The three binary dimensions
		// use a strength-2 orthogonal array: every pair of indexed, rollback and
		// profile values occurs once for each representation and surface. Writer CN
		// is assigned independently of the rollback outcome.
		coverage := []struct {
			indexed    bool
			rollback   bool
			seed       int64
			forceSpill bool
			writerCN   int
		}{
			{indexed: false, rollback: false, seed: 19, writerCN: 0},
			{indexed: false, rollback: true, seed: 71, forceSpill: true, writerCN: 0},
			{indexed: true, rollback: false, seed: 71, forceSpill: true, writerCN: 1},
			{indexed: true, rollback: true, seed: 19, writerCN: 1},
		}
		for _, representation := range []string{"inline", "unflushed_delete", "persisted_delete"} {
			for _, tc := range coverage {
				name := fmt.Sprintf("%s/index=%t/rollback=%t/seed=%d/spill=%t", representation, tc.indexed, tc.rollback, tc.seed, tc.forceSpill)
				t.Run(name, func(t *testing.T) {
					testCloneCommitMutationScenario(t, services, dbs, tc.writerCN, cloneMutationScenario{
						representation: representation, surface: surface, indexed: tc.indexed, rollback: tc.rollback,
						seed: tc.seed, forceSpill: tc.forceSpill, pairTargets: testing.Short(),
					})
				})
			}
		}
		// Ordinary rollback must also cover indexed per-mutation spills on both
		// table/database scopes and both writer CNs.
		if surface == "table_clone" || surface == "database_branch" {
			writerCN := 0
			if surface == "database_branch" {
				writerCN = 1
			}
			t.Run("indexed_spill_rollback", func(t *testing.T) {
				testCloneCommitMutationScenario(t, services, dbs, writerCN, cloneMutationScenario{
					representation: "unflushed_delete", surface: surface,
					indexed: true, rollback: true, seed: 71, forceSpill: true,
				})
			})
		}
		// Failure after final spill must roll back metadata, ordinary DML and
		// every logical clone together, including their secondary indexes.
		t.Run("commit_failure", func(t *testing.T) {
			testCloneCommitMutationScenario(t, services, dbs, 0, cloneMutationScenario{
				representation: "unflushed_delete", surface: surface,
				indexed: true, rollback: true, seed: 19, failCommit: true,
			})
		})
		// More than one wave of independent table/index writers must publish
		// together. src, peer, control and five extra tables form two full waves
		// with the four-worker clone limit. All tables also share source object
		// RowIDs, so table-ID isolation remains essential when retiring and
		// ordering their deletes.
		if strings.HasPrefix(surface, "database_") {
			for _, failCommit := range []bool{false, true} {
				t.Run(fmt.Sprintf("many_tables/fail=%t", failCommit), func(t *testing.T) {
					testCloneCommitMutationScenario(t, services, dbs, 1, cloneMutationScenario{
						representation: "unflushed_delete", surface: surface, indexed: true,
						rollback: failCommit, seed: 19, failCommit: failCommit,
						additionalTables: 5, forceCommitSpill: true,
					})
				})
			}
		}
	})
}

type cloneMutationScenario struct {
	representation   string
	surface          string
	indexed          bool
	rollback         bool
	seed             int64
	forceSpill       bool
	failCommit       bool
	additionalTables int
	forceCommitSpill bool
	pairTargets      bool
}

func testCloneCommitMutationScenario(t *testing.T, services [2]cnservice.Service, dbs [2]*sql.DB, writerCN int, scenario cloneMutationScenario) {
	t.Helper()
	representation, surface := scenario.representation, scenario.surface
	indexed, rollback, seed := scenario.indexed, scenario.rollback, scenario.seed
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	writer, err := dbs[writerCN].Conn(ctx)
	require.NoError(t, err)
	defer writer.Close()
	const srcDB, dstDB = "clone_commit_matrix_src", "clone_commit_matrix_dst"
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
		defer stop()
		_, err := writer.ExecContext(cleanup, "rollback")
		assert.NoError(t, err)
		for _, db := range []string{dstDB, srcDB} {
			_, err = dbs[writerCN].ExecContext(cleanup, "drop database if exists "+db)
			assert.NoError(t, err)
		}
		// The next scenario can reuse both names on the other CN.
		waitForLatestCommit(t, cleanup, services[writerCN], services[1-writerCN])
	}()
	exec := func(statement string) {
		t.Helper()
		_, err := writer.ExecContext(ctx, statement)
		require.NoError(t, err, statement)
	}
	checkTables := func(conn *sql.Conn, tables []string, models []map[int]int) {
		t.Helper()
		require.Len(t, tables, len(models))
		expected := make([][3]int, 0)
		for i, model := range models {
			for _, row := range cloneModelRows(model) {
				expected = append(expected, [3]int{i, row[0], row[1]})
			}
		}
		for _, forceIndex := range []bool{false, true} {
			if forceIndex && !indexed {
				continue
			}
			var query strings.Builder
			for i, table := range tables {
				if i > 0 {
					query.WriteString(" union all ")
				}
				fmt.Fprintf(&query, "select %d as table_index,id,a from %s", i, table)
				if forceIndex {
					query.WriteString(" force index(idx_a) where a between -1000000 and 1000000")
				}
			}
			query.WriteString(" order by table_index,id")
			func() {
				rows, err := conn.QueryContext(ctx, query.String())
				require.NoError(t, err, query.String())
				defer rows.Close()
				got := make([][3]int, 0, len(expected))
				for rows.Next() {
					var row [3]int
					require.NoError(t, rows.Scan(&row[0], &row[1], &row[2]))
					got = append(got, row)
				}
				require.NoError(t, rows.Err())
				require.Equal(t, expected, got, query.String())
			}()
		}
	}
	check := func(conn *sql.Conn, table string, model map[int]int) {
		t.Helper()
		checkTables(conn, []string{table}, []map[int]int{model})
	}
	exec("set session transaction_isolation='READ-COMMITTED'")
	exec("create database " + srcDB)
	columns := "id int primary key, a int"
	if indexed {
		columns += ", key idx_a(a)"
	}
	src := srcDB + ".src"
	exec("create table " + src + "(" + columns + ")")
	initial := map[int]int{}
	for first := 1; first <= 16; first += 8 {
		values := make([]string, 0, 8)
		for id := first; id < first+8; id++ {
			initial[id] = id * 11
			values = append(values, fmt.Sprintf("(%d,%d)", id, initial[id]))
		}
		exec("insert into " + src + " values " + strings.Join(values, ","))
		if representation != "inline" {
			exec("select mo_ctl('dn','flush','" + src + "')")
		}
	}
	exec("delete from " + src + " where id in (2,10)")
	delete(initial, 2)
	delete(initial, 10)
	exec("insert into " + src + " values (17,187),(18,198)")
	initial[17], initial[18] = 187, 198
	if representation == "persisted_delete" {
		exec("select mo_ctl('dn','flush','" + src + "')")
	}
	exec("create table " + srcDB + ".peer clone " + src)
	exec("create table " + srcDB + ".control(" + columns + ")")
	exec("insert into " + srcDB + ".control select * from " + src)
	extraNames := make([]string, scenario.additionalTables)
	for i := range extraNames {
		extraNames[i] = fmt.Sprintf("extra_%d", i)
		exec("create table " + srcDB + "." + extraNames[i] + " clone " + src)
	}
	isDatabase := strings.HasPrefix(surface, "database_")
	copyTable := dstDB + ".copy_t"
	if isDatabase {
		copyTable = dstDB + ".src"
	} else {
		exec("create database " + dstDB)
	}
	visibleAt := services[writerCN].GetTxnClient().GetLatestCommitTS()
	exec("begin")
	switch surface {
	case "table_clone":
		exec("create table " + copyTable + " clone " + src)
	case "table_branch":
		exec("data branch create table " + copyTable + " from " + src)
	case "database_clone":
		exec("create database " + dstDB + " clone " + srcDB)
	case "database_branch":
		exec("data branch create database " + dstDB + " from " + srcDB)
	}
	models := make([]map[int]int, 1, 2+len(extraNames))
	models[0] = cloneModelCopy(initial)
	tables := make([]string, 2, 2+len(extraNames))
	tables[0], tables[1] = copyTable, dstDB+".chain"
	mutationSerial := 0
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
				exec(fmt.Sprintf(suffix, srcDB+".control"))
			}
		}()
		change(models[target])
		// Full-table/index reads are expensive. Sample them periodically during
		// the mutation sequence; final verification below still checks every
		// model on both CNs.
		mutationSerial++
		if mutationSerial%4 == 0 {
			check(writer, tables[target], models[target])
		}
	}
	mutate(0, "delete from %s where id=3", func(m map[int]int) { delete(m, 3) })
	// First rewrite leaves an inherited delete in the other object.
	check(writer, src, initial)
	check(writer, srcDB+".peer", initial)
	exec("create table " + tables[1] + " clone " + tables[0])
	models = append(models, cloneModelCopy(models[0]))
	mutate(1, "delete from %s where id=4", func(m map[int]int) { delete(m, 4) })
	mutate(0, "insert into %s values(2,2222)", func(m map[int]int) { m[2] = 2222 })
	mutate(0, "update %s set id=104,a=-44 where id=4", func(m map[int]int) { delete(m, 4); m[104] = -44 })
	for i, name := range extraNames {
		tables = append(tables, dstDB+"."+name)
		models = append(models, cloneModelCopy(initial))
		target := len(tables) - 1
		id := 3 + i%6
		mutate(target, fmt.Sprintf("delete from %%s where id=%d", id), func(m map[int]int) { delete(m, id) })
		mutate(target, fmt.Sprintf("insert into %%s values(%d,%d)", 3000+i, -3000-i), func(m map[int]int) { m[3000+i] = -3000 - i })
	}
	// In the short matrix, replay the first four mutation kinds on the
	// opposite targets. Each table sees a delete, an insert, a value update
	// and a PK update. Dedicated spill/commit cases and non-short runs keep
	// the original 24-step random walk.
	rng := rand.New(rand.NewSource(seed))
	var firstTargets [4]int
	steps := 24
	if scenario.pairTargets {
		require.Len(t, tables, 2)
		steps = 2 * len(firstTargets)
	}
	for step := 0; step < steps; step++ {
		target := rng.Intn(len(tables))
		if step < len(firstTargets) {
			firstTargets[step] = target
		} else if scenario.pairTargets {
			target = 1 - firstTargets[step-len(firstTargets)]
		}
		rows := cloneModelRows(models[target])
		id := rows[rng.Intn(len(rows))][0]
		value := rng.Intn(2001) - 1000
		switch step % len(firstTargets) {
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
	if rollback {
		// Rollback removes destination tables, including any destinations not
		// sampled above. Validate every transactional result before cleanup.
		checkTables(writer,
			append([]string{srcDB + ".control"}, tables...),
			append([]map[int]int{models[0]}, models...),
		)
	}
	if scenario.failCommit {
		commit()
		exec("rollback")
	} else if rollback {
		exec("rollback")
	} else {
		commit()
		visibleAt = services[writerCN].GetTxnClient().GetLatestCommitTS()
	}
	for cn, db := range dbs {
		applied, err := services[cn].GetTxnClient().WaitLogTailAppliedAt(ctx, visibleAt)
		require.NoError(t, err)
		require.True(t, visibleAt.Less(applied))
		func() {
			reader, err := db.Conn(ctx)
			require.NoError(t, err)
			defer reader.Close()
			tablesToCheck := []string{src, srcDB + ".peer"}
			modelsToCheck := []map[int]int{initial, initial}
			for _, name := range extraNames {
				tablesToCheck = append(tablesToCheck, srcDB+"."+name)
				modelsToCheck = append(modelsToCheck, initial)
			}
			if rollback {
				tablesToCheck = append(tablesToCheck, srcDB+".control")
				modelsToCheck = append(modelsToCheck, initial)
				checkTables(reader, tablesToCheck, modelsToCheck)
				var names string
				require.NoError(t, reader.QueryRowContext(ctx, "select ifnull(group_concat(relname order by relname),'') from mo_catalog.mo_tables where account_id=0 and reldatabase=?", dstDB).Scan(&names))
				require.Empty(t, names, "rollback must remove every destination table")
				return
			}
			tablesToCheck = append(tablesToCheck, srcDB+".control")
			modelsToCheck = append(modelsToCheck, models[0])
			tablesToCheck = append(tablesToCheck, tables...)
			modelsToCheck = append(modelsToCheck, models...)
			if isDatabase {
				tablesToCheck = append(tablesToCheck, dstDB+".peer", dstDB+".control")
				modelsToCheck = append(modelsToCheck, initial, initial)
			}
			checkTables(reader, tablesToCheck, modelsToCheck)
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
