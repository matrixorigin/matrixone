// Copyright 2026 Matrix Origin
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package isolated

import (
	"context"
	"database/sql"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	pbtxn "github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/txn/trace"
	"github.com/stretchr/testify/require"
)

type queryPublicationTxnTrace struct {
	trace.Service
	write func(client.TxnOperator, uint64, string, *batch.Batch)
}

func (s queryPublicationTxnTrace) TxnWrite(op client.TxnOperator, table uint64, kind string, b *batch.Batch) {
	s.Service.TxnWrite(op, table, kind, b)
	s.write(op, table, kind, b)
}

func TestQueryPublicationOptimisticSourceDDL(t *testing.T) {
	cluster := startAccountLockClusterWithCNConfig(t, 1, func(cfg *cnservice.Config) {
		// The publisher, subscriber and system sessions share this CN.
		cfg.Txn.EnableCNBasedConsistency = 1
	}, lockservice.Config{})
	system, service := openAccountLockSQL(t, cluster, 0)
	cn, err := cluster.GetCNService(0)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()

	exec := func(db *sql.DB, statement string) {
		t.Helper()
		_, err := db.ExecContext(ctx, statement)
		require.NoError(t, err, statement)
	}
	exec(system, "create account qp_writer admin_name 'a' identified by '111'")
	exec(system, "create account qp_reader admin_name 'a' identified by '111'")
	exec(system, "create account qp_other admin_name 'a' identified by '111'")
	open := func(account string) *sql.DB {
		t.Helper()
		db, err := sql.Open("mysql", fmt.Sprintf("%s#a#accountadmin:111@tcp(127.0.0.1:%d)/", account, cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, db.Close()) })
		return db
	}
	publisher, subscriber, other := open("qp_writer"), open("qp_reader"), open("qp_other")
	exec(publisher, "create database src")
	for _, name := range []string{"a", "b", "side", "unchanged", "reverse_race", "commit_race", "legacy_a", "legacy_b", "legacy_drop", "legacy_guard", "flush_control", "flush_legacy", "flush_indexed"} {
		exec(publisher, "create table src."+name+" (id int primary key, v int unique)")
		exec(publisher, "insert into src."+name+" values (1,10),(2,20)")
	}

	type identity struct {
		physical, logical uint64
		version           uint32
	}
	getIdentity := func(name string) (id identity) {
		t.Helper()
		require.NoError(t, publisher.QueryRowContext(ctx,
			"select rel_id, rel_logical_id, rel_version from mo_catalog.mo_tables where reldatabase='src' and relname=?", name).
			Scan(&id.physical, &id.logical, &id.version))
		return
	}
	expectCount := func(db *sql.DB, sql string, want int) {
		t.Helper()
		var got int
		require.NoError(t, db.QueryRowContext(ctx, sql).Scan(&got), sql)
		require.Equal(t, want, got, sql)
	}
	begin := func() *sql.Tx {
		t.Helper()
		txn, err := publisher.BeginTx(ctx, nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = txn.Rollback() })
		return txn
	}
	txnExec := func(txn *sql.Tx, statement string) sql.Result {
		t.Helper()
		result, err := txn.ExecContext(ctx, statement)
		require.NoError(t, err, statement)
		return result
	}

	// These races need the same physical truncate to stay in the caller's
	// transaction. An unrestricted DELETE on our source tables takes the
	// truncate optimization without the client TRUNCATE implicit commit.
	txnTruncate := func(txn *sql.Tx, name string) sql.Result {
		t.Helper()
		return txnExec(txn, "delete from src."+name)
	}

	runtime := moruntime.ServiceRuntime(service)
	previousMode, _ := runtime.GetGlobalVariables(moruntime.TxnMode)
	previousIsolation, _ := runtime.GetGlobalVariables(moruntime.TxnIsolation)
	runtime.SetGlobalVariables(moruntime.TxnMode, pbtxn.TxnMode_Optimistic)
	runtime.SetGlobalVariables(moruntime.TxnIsolation, pbtxn.TxnIsolation_SI)
	defer runtime.SetGlobalVariables(moruntime.TxnMode, previousMode)
	defer runtime.SetGlobalVariables(moruntime.TxnIsolation, previousIsolation)

	oldA, oldB := getIdentity("a"), getIdentity("b")
	first, second := begin(), begin()
	for _, test := range []struct {
		txn  *sql.Tx
		name string
		id   int
	}{{first, "a", 1}, {second, "b", 2}} {
		deleted, err := txnExec(test.txn, "delete from src."+test.name).RowsAffected()
		require.NoError(t, err)
		require.Equal(t, int64(2), deleted)
		txnExec(test.txn, fmt.Sprintf("update src.side set v=v+1 where id=%d", test.id))
	}
	require.NoError(t, first.Commit())
	require.NoError(t, second.Commit())
	newA, newB := getIdentity("a"), getIdentity("b")
	require.NotEqual(t, oldA.physical, newA.physical)
	require.NotEqual(t, oldB.physical, newB.physical)
	require.Equal(t, oldA.logical, newA.logical)
	require.Equal(t, oldB.logical, newB.logical)
	expectCount(publisher, "select count(*) from src.a", 0)
	expectCount(publisher, "select count(*) from src.b", 0)
	expectCount(publisher, "select sum(v) from src.side", 32)

	exec(publisher, "insert into src.a values (1,10)")
	exec(publisher, "insert into src.b values (1,10)")
	// Keep TRUNCATE on the fixed snapshot until publication commits its two
	// source writes. The unrelated DML may commit despite touching a JOIN source.
	truncate, dml := begin(), begin()
	deleted, err := txnTruncate(truncate, "b").RowsAffected()
	require.NoError(t, err)
	require.Equal(t, int64(1), deleted)
	txnExec(dml, "update src.unchanged set v=11 where id=1")
	oldJoin, oldUnchanged := getIdentity("b"), getIdentity("unchanged")
	exec(publisher, "create publication join_pub database src query "+
		"(select b.id, a.v from b join unchanged a on a.id=b.id) account qp_reader")
	commitErr := truncate.Commit()
	require.ErrorContains(t, commitErr, "w-w conflict")
	require.NoError(t, dml.Commit())
	require.Equal(t, oldJoin, getIdentity("b"))
	require.Equal(t, oldUnchanged, getIdentity("unchanged"))

	exec(subscriber, "create database sub from qp_writer publication join_pub")
	prepared, err := subscriber.PrepareContext(ctx, "select v from sub.join_pub where id = ?")
	require.NoError(t, err)
	defer prepared.Close()
	var value int
	require.NoError(t, prepared.QueryRowContext(ctx, 1).Scan(&value))
	require.Equal(t, 11, value)
	_, err = other.ExecContext(ctx, "create database sub from qp_writer publication join_pub")
	require.Error(t, err)

	exec(publisher, "truncate table src.b")
	require.NotEqual(t, oldJoin.physical, getIdentity("b").physical)
	require.ErrorIs(t, prepared.QueryRowContext(ctx, 1).Scan(&value), sql.ErrNoRows)
	exec(publisher, "insert into src.b values (1,40)")
	require.NoError(t, prepared.QueryRowContext(ctx, 1).Scan(&value))
	require.Equal(t, 11, value)

	// Hold registration after binding but before the publication insert.
	// Optimistic DDL does not wait on the publisher row and must be able to
	// commit first. Registration must reject its changed source binding.
	var publicationID uint64
	require.NoError(t, system.QueryRowContext(ctx, "select rel_id from mo_catalog.mo_tables where reldatabase='mo_catalog' and relname='mo_pubs' and account_id=0").Scan(&publicationID))
	entered, released := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(released) })
	defer release()
	testingContext := moruntime.MustGetTestingContext(service)
	firstLock := sync.OnceFunc(func() { close(entered) })
	testingContext.SetBeforeLockFunc(func(_ []byte, tableID uint64) {
		if tableID == publicationID {
			firstLock()
			select {
			case <-released:
			case <-ctx.Done():
			}
		}
	})
	defer testingContext.SetBeforeLockFunc(nil)
	registration := make(chan error, 1)
	var workers sync.WaitGroup
	defer workers.Wait()
	defer release()
	workers.Go(func() {
		_, err := publisher.ExecContext(ctx, "create publication reverse_pub database src query (select id from reverse_race) account qp_reader")
		registration <- err
	})
	select {
	case <-entered:
	case err := <-registration:
		t.Fatalf("registration ended before the catalog insert: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	oldRace := getIdentity("reverse_race")
	exec(publisher, "truncate table src.reverse_race")
	require.NotEqual(t, oldRace.physical, getIdentity("reverse_race").physical)
	release()
	require.ErrorContains(t, <-registration, "def changed")
	expectCount(system, "select count(*) from mo_catalog.mo_pubs where pub_name='reverse_pub'", 0)
	exec(publisher, "create publication reverse_pub database src query (select id from reverse_race) account qp_reader")
	var raw []byte
	require.NoError(t, system.QueryRowContext(ctx, "select query_definition from mo_catalog.mo_pubs where pub_name='reverse_pub'").Scan(&raw))
	definition, err := pubsub.DecodeQueryPublication(string(raw))
	require.NoError(t, err)
	require.Len(t, definition.Sources, 1)
	require.Equal(t, getIdentity("reverse_race").physical, definition.Sources[0].PhysicalID)
	testingContext.SetBeforeLockFunc(nil)

	// In this order, the publisher stages its exact source write first.
	// Hold its commit before sending to TN, then let optimistic DDL win.
	oldCommitRace := getIdentity("commit_race")
	commitReady, commitRelease := make(chan struct{}), make(chan struct{})
	allowCommit := sync.OnceFunc(func() { close(commitRelease) })
	defer allowCommit()
	traceService := trace.GetService(service)
	defer runtime.SetGlobalVariables(moruntime.TxnTraceService, traceService)
	runtime.SetGlobalVariables(moruntime.TxnTraceService, queryPublicationTxnTrace{
		Service: traceService,
		write: func(op client.TxnOperator, table uint64, kind string, b *batch.Batch) {
			if table != catalog.MO_TABLES_LOGICAL_ID_INDEX_ID || kind != "insert" || !op.Txn().IsPessimistic() ||
				vector.GetFixedAtNoTypeCheck[uint64](b.Vecs[1], 0) != oldCommitRace.logical {
				return
			}
			op.AppendEventCallback(client.CommitEvent, client.NewTxnEventCallback(func(ctx context.Context, _ client.TxnOperator, event client.TxnEvent, _ any) error {
				if !event.CostEvent {
					close(commitReady)
					select {
					case <-commitRelease:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				return nil
			}))
		},
	})
	workers.Go(func() {
		_, err := publisher.ExecContext(ctx, "create publication commit_pub database src query (select id from commit_race) account qp_reader")
		registration <- err
	})
	select {
	case <-commitReady:
	case err := <-registration:
		t.Fatalf("registration ended before the source-index write reached commit: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	exec(publisher, "truncate table src.commit_race")
	require.NotEqual(t, oldCommitRace.physical, getIdentity("commit_race").physical)
	allowCommit()
	require.ErrorContains(t, <-registration, "w-w conflict")
	expectCount(system, "select count(*) from mo_catalog.mo_pubs where pub_name='commit_pub'", 0)
	expectCount(system, "select count(*) from mo_catalog.mo_subs where pub_name='commit_pub'", 0)
	runtime.SetGlobalVariables(moruntime.TxnTraceService, traceService)

	const sourceIndex = "mo_catalog.__mo_index_unique_mo_tables_logical_id"
	oldLegacyA, oldLegacyB := getIdentity("legacy_a"), getIdentity("legacy_b")
	oldLegacyGuard, oldLegacyDrop := getIdentity("legacy_guard"), getIdentity("legacy_drop")
	legacyKeys := fmt.Sprintf(" where __mo_index_idx_col in (%d,%d,%d,%d)",
		oldLegacyA.logical, oldLegacyB.logical, oldLegacyGuard.logical, oldLegacyDrop.logical)
	exec(system, "delete from "+sourceIndex+legacyKeys)
	expectCount(system, "select count(*) from "+sourceIndex+legacyKeys, 0)
	legacyA, legacyB := begin(), begin()
	txnExec(legacyA, "delete from src.legacy_a")
	txnExec(legacyB, "delete from src.legacy_b")
	require.NoError(t, legacyA.Commit())
	require.NoError(t, legacyB.Commit())
	require.NotEqual(t, oldLegacyA.physical, getIdentity("legacy_a").physical)
	require.NotEqual(t, oldLegacyB.physical, getIdentity("legacy_b").physical)

	legacyGuard := begin()
	txnTruncate(legacyGuard, "legacy_guard")
	exec(publisher, "create publication legacy_pub database src query (select id from legacy_guard) account qp_reader")
	err = legacyGuard.Commit()
	require.Error(t, err)
	require.Regexp(t, `(?i)w-w conflict|duplicate entry`, err.Error())
	require.Equal(t, oldLegacyGuard, getIdentity("legacy_guard"))

	// Direct DROP would have no key to delete on this older snapshot. Its
	// publisher write still conflicts with the registration that adds the key.
	legacyDrop := begin()
	txnExec(legacyDrop, "drop table src.legacy_drop")
	exec(publisher, "create publication legacy_drop_pub database src query (select id from legacy_drop) account qp_reader")
	require.ErrorContains(t, legacyDrop.Commit(), "w-w conflict")
	require.Equal(t, oldLegacyDrop, getIdentity("legacy_drop"))
	dropKey := fmt.Sprintf(" where __mo_index_idx_col=%d", oldLegacyDrop.logical)
	expectCount(system, "select count(*) from "+sourceIndex+dropKey, 1)
	exec(publisher, "drop table src.legacy_drop")
	expectCount(system, "select count(*) from "+sourceIndex+dropKey, 0)

	// An optimistic RC transaction can follow its publisher's tombstone to
	// a newer row by key after flush. A physical move alone is safe, whereas
	// registration between the write's snapshot and that move must conflict.
	runtime.SetGlobalVariables(moruntime.TxnIsolation, pbtxn.TxnIsolation_RC)
	rowID := func(statement string) string {
		t.Helper()
		var id string
		require.NoError(t, system.QueryRowContext(ctx, statement).Scan(&id))
		return id
	}
	cnService := cn.RawService().(cnservice.Service)
	flushAndCheck := func(table, rowQuery string) {
		t.Helper()
		before := rowID(rowQuery)
		var result string
		require.NoError(t, system.QueryRowContext(ctx, "select mo_ctl('dn','flush',?)", table).Scan(&result))
		require.Contains(t, result, "OK")
		// The flush commits on the TN outside the CN's SQL transaction client.
		frontier, _ := cnService.GetClock().Now()
		_, err := cnService.GetTxnClient().WaitLogTailAppliedAt(ctx, frontier)
		require.NoError(t, err)
		require.NotEqual(t, before, rowID(rowQuery), "flush must move the physical row")
	}
	const publisherRow = "select __mo_rowid from mo_catalog.mo_account where account_name='qp_writer'"
	for _, fixture := range []struct {
		table     string
		legacy    bool
		competing bool
	}{{"flush_control", true, false}, {"flush_legacy", true, true}, {"flush_indexed", false, true}} {
		before := getIdentity(fixture.table)
		indexKey := fmt.Sprintf(" where __mo_index_idx_col=%d", before.logical)
		if fixture.legacy {
			exec(system, "delete from "+sourceIndex+indexKey)
			expectCount(system, "select count(*) from "+sourceIndex+indexKey, 0)
		}
		ddl := begin()
		if fixture.legacy {
			if fixture.competing {
				// The subsequent missing-index DROP can update an account row
				// that is already owned by this transaction's earlier TRUNCATE.
				txnTruncate(ddl, "a")
			}
			txnExec(ddl, "drop table src."+fixture.table)
		} else {
			txnTruncate(ddl, fixture.table)
		}
		if fixture.competing {
			exec(publisher, "create publication pub_"+fixture.table+" database src query (select id from "+fixture.table+") account qp_reader")
		}
		flushAndCheck("mo_catalog.mo_account", publisherRow)
		if !fixture.legacy {
			flushAndCheck(sourceIndex, "select __mo_rowid from "+sourceIndex+indexKey)
		}
		var seen int
		require.NoError(t, ddl.QueryRowContext(ctx, "select 1").Scan(&seen))
		require.Equal(t, 1, seen)
		commitErr := ddl.Commit()
		if fixture.competing {
			require.ErrorContains(t, commitErr, "w-w conflict")
			require.Equal(t, before, getIdentity(fixture.table))
			expectCount(publisher, "select count(*) from src."+fixture.table, 2)
			expectCount(system, "select count(*) from "+sourceIndex+indexKey, 1)
		} else {
			require.NoError(t, commitErr)
			expectCount(publisher, "select count(*) from mo_catalog.mo_tables where reldatabase='src' and relname='"+fixture.table+"'", 0)
			expectCount(system, "select count(*) from "+sourceIndex+indexKey, 0)
		}
	}

	// These RC transactions advance their snapshots after staging the old
	// index tombstone. TN still validates it against the committed version.
	runtime.SetGlobalVariables(moruntime.TxnMode, pbtxn.TxnMode_Pessimistic)
	runtime.SetGlobalVariables(moruntime.TxnIsolation, pbtxn.TxnIsolation_RC)
	exec(publisher, "create table src.pess_comment (id int primary key)")
	oldPessComment := getIdentity("pess_comment")
	pessComment := begin()
	txnExec(pessComment, "alter table src.pess_comment comment='changed comment'")
	exec(publisher, "create publication comment_pub database src query (select id from pess_comment) account qp_reader")
	var marker int
	require.NoError(t, pessComment.QueryRowContext(ctx, "select 1").Scan(&marker))
	require.Equal(t, 1, marker)
	err = pessComment.Commit()
	require.Error(t, err)
	require.Regexp(t, `(?i)w-w conflict|duplicate entry`, err.Error())
	require.Equal(t, oldPessComment, getIdentity("pess_comment"))
	// A point scan can return one row even if this internal unique index
	// mistakenly has two live rows at the same key.
	countCommentIndex := fmt.Sprintf("select sum(case when __mo_index_idx_col=%d then 1 else 0 end) from %s", oldPessComment.logical, sourceIndex)
	expectCount(system, countCommentIndex, 1)
	exec(publisher, "alter table src.pess_comment comment='changed comment'")
	expectCount(system, countCommentIndex, 1)
	exec(publisher, "drop table src.pess_comment")
	expectCount(system, countCommentIndex, 0)

	exec(publisher, "create table src.pess_drop (id int primary key)")
	oldPessDrop := getIdentity("pess_drop")
	pessDrop := begin()
	txnExec(pessDrop, "drop table src.pess_drop")
	exec(publisher, "create publication pess_pub database src query (select id from pess_drop) account qp_reader")
	require.NoError(t, pessDrop.QueryRowContext(ctx, "select 1").Scan(&marker))
	require.Equal(t, 1, marker)
	err = pessDrop.Commit()
	require.Error(t, err)
	require.Regexp(t, `(?i)w-w conflict|duplicate entry`, err.Error())
	require.Equal(t, oldPessDrop, getIdentity("pess_drop"))
	countDropIndex := fmt.Sprintf("select sum(case when __mo_index_idx_col=%d then 1 else 0 end) from %s", oldPessDrop.logical, sourceIndex)
	expectCount(system, countDropIndex, 1)
	exec(publisher, "drop table src.pess_drop")
	expectCount(system, countDropIndex, 0)

	exec(publisher, "create table src.repeat_ddl (id int primary key, spare int)")
	oldRepeat := getIdentity("repeat_ddl")
	repeat := begin()
	txnTruncate(repeat, "repeat_ddl")
	txnExec(repeat, "alter table src.repeat_ddl comment='first version'")
	txnTruncate(repeat, "repeat_ddl")
	txnExec(repeat, "alter table src.repeat_ddl comment='second version'")
	txnExec(repeat, "insert into src.repeat_ddl values (9, 20)")
	require.NoError(t, repeat.Commit())
	require.NotEqual(t, oldRepeat.physical, getIdentity("repeat_ddl").physical)
	exec(publisher, "rename table src.repeat_ddl to src.renamed_ddl")
	renamed := getIdentity("renamed_ddl")
	require.Equal(t, oldRepeat.logical, renamed.logical)
	exec(publisher, "alter table src.renamed_ddl drop column spare, algorithm=copy")
	copied := getIdentity("renamed_ddl")
	require.NotEqual(t, renamed.physical, copied.physical)
	require.Equal(t, oldRepeat.logical, copied.logical)
	expectCount(publisher, "select id from src.renamed_ddl", 9)
	expectCount(system, fmt.Sprintf("select sum(case when __mo_index_idx_col=%d then 1 else 0 end) from %s", copied.logical, sourceIndex), 1)
}
