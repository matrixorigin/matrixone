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

package issues

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/iscp"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	pblock "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/queryservice"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/require"
)

type issue31401CopyObserver struct {
	executor.SQLExecutor
	copies       atomic.Int32
	retired      atomic.Int32
	refreshes    atomic.Int32
	afterRefresh func() error
	replicas     sync.Map
	// Optional barriers/failure injection operate at existing nested SQL calls.
	hooksMu          sync.RWMutex
	beforeCreate     func(context.Context, string, executor.Options) error
	afterCopy        func(context.Context, int32) error
	beforeRetire     func(context.Context, string, executor.Options) error
	beforeRecreate   func() error
	beforeSourceDrop func() error
	afterRetire      func(context.Context) error
}

func TestIssue31401AlterCopyRebuildTransaction(t *testing.T) {
	fixtureRunID := time.Now().UnixNano()
	runAuthenticatedClusterTest(t, func(cluster embed.Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db := openIssue277xxDB(t, cn.GetServiceConfig().CN.Frontend.Port)
		defer db.Close()
		for _, scenario := range []string{"commit", "rollback", "borrowed", "retire_error", "copy_error", "cancel_rebuild", "no_change", "plugin", "lineage", "lineage_removed", "late_lineage", "fk_grant", "late_lineage_error", "create_error", "publish_retry",
			"master_commit", "master_copy_error",
			"scalar_commit", "scalar_rollback", "scalar_borrowed", "scalar_retire_error", "scalar_copy_error", "scalar_cancel_rebuild", "scalar_no_change", "scalar_lineage", "scalar_late_lineage", "scalar_late_lineage_error", "scalar_create_error", "scalar_publish_retry"} {
			t.Run(scenario, func(t *testing.T) {
				mode := strings.TrimPrefix(strings.TrimPrefix(scenario, "scalar_"), "master_")
				scalar := strings.HasPrefix(scenario, "scalar_")
				master := strings.HasPrefix(scenario, "master_")
				ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
				defer cancel()
				name := fmt.Sprintf("issue31401_txn_%d_%s", fixtureRunID, scenario)
				// Run-scoped names preserve direct creation without allowing stale
				// catalog state from an earlier shared-cluster run to collide.
				execSQLRequire(t, ctx, db, "create database `"+name+"`")
				defer func() {
					clean, stop := context.WithTimeout(context.Background(), 10*time.Second)
					defer stop()
					if _, err := db.ExecContext(clean, "drop database if exists `"+name+"`"); err != nil {
						t.Errorf("drop issue31401 database %s: %v", name, err)
					}
				}()
				lineageRemoved := mode == "lineage_removed"
				lineageMode := mode == "lineage" || mode == "late_lineage" || lineageRemoved
				extra := ""
				if mode == "fk_grant" {
					execSQLRequire(t, ctx, db, "create table "+name+".parent(id int primary key)")
					execSQLRequire(t, ctx, db, "insert into "+name+".parent values(1)")
					extra = ",pid int default 1,constraint fk foreign key(pid) references " + name + ".parent(id)"
				}
				var savedFulltextSetting int
				if mode == "plugin" {
					savedFulltextSetting = queryIssue277xxInt(t, ctx, db, "select @@experimental_fulltext2_index")
					execSQLRequire(t, ctx, db, "set experimental_fulltext2_index=1")
					extra = ",body text default 'needle',FULLTEXT2 ft(body)"
				}
				indexes := ",unique key uq(v),key idx_v(v)"
				if scalar {
					indexes = ""
				} else if master {
					indexes = ",body varchar(20) default 'needle',index idx_v using master(body)"
				}
				execSQLRequire(t, ctx, db, "create table "+name+".t(id int primary key,v int"+indexes+extra+")")
				execSQLRequire(t, ctx, db, "insert into "+name+".t(id,v) values(1,10),(2,20),(3,30),(6,60)")
				if mode == "lineage" {
					execSQLRequire(t, ctx, db, "data branch create table "+name+".branch from "+name+".t")
				}
				if lineageRemoved {
					execSQLRequire(t, ctx, db, "create snapshot "+name+" for table "+name+" t")
					defer func() {
						cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
						defer stop()
						if _, err := db.ExecContext(cleanup, "drop snapshot if exists "+name); err != nil {
							t.Errorf("drop issue31401 snapshot %s: %v", name, err)
						}
					}()
				}
				if mode == "fk_grant" {
					execSQLRequire(t, ctx, db, "create role "+name)
					defer func() {
						cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
						defer stop()
						if _, err := db.ExecContext(cleanup, "drop role if exists "+name); err != nil {
							t.Errorf("drop issue31401 role %s: %v", name, err)
						}
					}()
					execSQLRequire(t, ctx, db, "grant select on table "+name+".t to "+name)
				}

				conn, err := db.Conn(ctx)
				require.NoError(t, err)
				defer conn.Close()
				if mode == "plugin" {
					defer func() {
						cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
						defer stop()
						_, _ = conn.ExecContext(cleanup, fmt.Sprintf("set experimental_fulltext2_index=%d", savedFulltextSetting))
					}()
				}
				defer func() { _, _ = conn.ExecContext(context.WithoutCancel(ctx), "rollback") }()
				var connectionID uint32
				require.NoError(t, conn.QueryRowContext(ctx, "select connection_id()").Scan(&connectionID))
				prepared, proceed, rebuilding := make(chan struct{}), make(chan struct{}), make(chan struct{})
				var once sync.Once
				release := func() { once.Do(func() { close(proceed) }) }
				defer release()
				observer := issue31401Observe(t, cn.ServiceID())
				var sourceTableID, sourceJobID uint64
				var taskPreserved atomic.Bool
				if mode == "plugin" {
					require.NoError(t, db.QueryRowContext(ctx, "select table_id,job_id from mo_catalog.mo_iscp_log where table_id=(select rel_id from mo_catalog.mo_tables where reldatabase=? and relname='t') and job_name='index_ft' and drop_at is null", name).Scan(&sourceTableID, &sourceJobID))
					// The daemon can run on any CN in the shared fixture. Fence all
					// candidates, including not-yet-started executor generations.
					key := iscp.NewJobRuntimeKey(0, sourceTableID, "index_ft", sourceJobID)
					var fenced []string
					defer func() {
						for _, sid := range fenced {
							iscp.RemoveCNJobFence(sid, key)
						}
					}()
					cluster.ForeachServices(func(service embed.ServiceOperator) bool {
						if service.ServiceType() != metadata.ServiceType_CN {
							return true
						}
						sid := service.ServiceID()
						iscp.InstallCNJobFence(sid, key, 5*time.Minute)
						fenced = append(fenced, sid)
						if running, ok := iscp.GetExecutorRuntime(sid); ok {
							t.Logf("draining source job on %s", sid)
							require.NoError(t, running.CancelAndDrainJobConsumer(ctx, 0, sourceTableID, "index_ft", sourceJobID))
						}
						return true
					})
					observer.hooksMu.Lock()
					observer.afterRetire = func(checkCtx context.Context) error {
						var count int
						err := db.QueryRowContext(checkCtx, "select count(*) from mo_catalog.mo_iscp_log where table_id=? and job_id=? and drop_at is null", sourceTableID, sourceJobID).Scan(&count)
						if err != nil {
							return err
						}
						if count != 1 {
							return fmt.Errorf("source job changed during private DROP: %d", count)
						}
						taskPreserved.Store(true)
						return nil
					}
					observer.hooksMu.Unlock()
				}
				observer.hooksMu.Lock()
				observer.afterCopy = func(callCtx context.Context, n int32) error {
					if n == 1 {
						close(prepared)
						select {
						case <-proceed:
							return nil
						case <-callCtx.Done():
							return callCtx.Err()
						}
					}
					if n == 2 && mode == "copy_error" {
						return errors.New("injected second copy failure")
					}
					if n == 2 && mode == "cancel_rebuild" {
						close(rebuilding)
						<-callCtx.Done()
						return callCtx.Err()
					}
					return nil
				}
				if mode == "retire_error" {
					observer.beforeRetire = func(context.Context, string, executor.Options) error {
						return errors.New("injected replica retirement failure")
					}
				}
				if mode == "lineage" && !scalar || lineageRemoved {
					observer.beforeRetire = func(ctx context.Context, replica string, opts executor.Options) error {
						// Read the first private generation in the ALTER transaction
						// after the concurrent writes, before the second COPY can hide
						// a mismatch. Read the hidden index directly to rule out a scan fallback.
						opts = opts.WithStatementOption(executor.StatementOption{}.WithDisableLock())
						engine := cn.RawService().(cnservice.Service).GetEngine()
						database, err := engine.Database(ctx, name, opts.Txn())
						if err != nil {
							return err
						}
						relation, err := database.Relation(ctx, replica, nil)
						if err != nil {
							return err
						}
						var indexTable string
						for _, index := range relation.GetTableDef(ctx).Indexes {
							if index.IndexName == "idx_v" {
								indexTable = index.IndexTableName
								break
							}
						}
						if indexTable == "" {
							return errors.New("missing hidden table for the first replica's idx_v")
						}
						table := sqlquote.QualifiedIdent(name, replica)
						hidden := sqlquote.QualifiedIdent(name, indexTable)
						matches, err := observer.SQLExecutor.Exec(ctx, "select count(distinct b.id) from "+table+
							" b join "+hidden+" i on b.id=i.__mo_index_pri_col and i.__mo_index_idx_col=serial_full(b.v,b.id)"+
							" where (b.id,b.v) in ((1,10),(2,20),(3,30),(6,60))", opts)
						if err != nil {
							return err
						}
						defer matches.Close()
						got := executor.GetFixedRows[int64](matches.Batches[0].Vecs[0])[0]
						if got != 4 {
							return fmt.Errorf("first lineage replica has %d matching old rows and index entries, want 4", got)
						}
						return nil
					}
				}
				if mode == "create_error" {
					observer.beforeRecreate = func() error { return errors.New("injected replica recreation failure") }
				}
				if mode == "publish_retry" {
					observer.beforeSourceDrop = func() error { return moerr.NewTxnNeedRetryNoCtx() }
				}
				observer.hooksMu.Unlock()
				before := []string{"update " + name + ".t set v=11 where id=1", "delete from " + name + ".t where id=2", "insert into " + name + ".t(id,v) values(4,40)"}
				alterSQL := "alter table " + name + ".t add column d int default 7"
				if master {
					alterSQL += " first, algorithm=copy"
				}
				if mode == "late_lineage_error" {
					execSQLRequire(t, ctx, db, "create table "+name+".guard(id int primary key)")
					before = []string{"insert into " + name + ".guard values(1)"}
				}

				if mode != "borrowed" && !lineageMode {
					_, err = conn.ExecContext(ctx, "begin")
					require.NoError(t, err)
					for _, query := range before {
						_, err = conn.ExecContext(ctx, query)
						require.NoError(t, err)
					}
				}
				done := make(chan error, 1)
				joined := false
				defer func() {
					release()
					cancel()
					if !joined {
						<-done
					}
				}()
				go func() {
					if mode == "borrowed" {
						done <- cn.RawService().(cnservice.Service).GetSQLExecutor().ExecTxn(ctx, func(tx executor.TxnExecutor) error {
							for _, query := range append(before, alterSQL) {
								res, err := tx.Exec(query, executor.StatementOption{})
								if err != nil {
									return err
								}
								res.Close()
							}
							return nil
						}, executor.Options{}.WithAccountID(0).WithDatabase(name).WithTxnMode(txn.TxnMode_Pessimistic).WithTxnIsolation(txn.TxnIsolation_RC))
						return
					}
					_, err := conn.ExecContext(ctx, alterSQL)
					done <- err
				}()
				select {
				case <-prepared:
				case err := <-done:
					joined = true
					t.Fatalf("ALTER did not prepare: %v", err)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				if mode == "late_lineage" || mode == "late_lineage_error" {
					execSQLRequire(t, ctx, db, "data branch create table "+name+".branch from "+name+".t")
				}
				if lineageRemoved {
					execSQLRequire(t, ctx, db, "drop snapshot "+name)
				}
				if mode != "no_change" {
					for _, query := range []string{"insert into " + name + ".t(id,v) values(5,50)", "update " + name + ".t set v=31 where id=3", "delete from " + name + ".t where id=6"} {
						execSQLRequire(t, ctx, db, query)
					}
				}
				release()
				if mode == "cancel_rebuild" {
					select {
					case <-rebuilding:
					case err := <-done:
						joined = true
						t.Fatalf("ALTER did not rebuild: %v", err)
					case <-ctx.Done():
						t.Fatal(ctx.Err())
					}
					_, err = db.ExecContext(ctx, fmt.Sprintf("kill query %d", connectionID))
					require.NoError(t, err)
				}
				err = <-done
				joined = true
				failed := mode == "publish_retry" || mode == "create_error" || mode == "retire_error" || mode == "copy_error" || mode == "cancel_rebuild" || mode == "late_lineage_error"
				if failed {
					requireIssue277xxMySQLError(t, err, 20601)
					require.Zero(t, queryIssue277xxInt(t, ctx, db, "select count(*) from mo_catalog.mo_columns where att_database=? and att_relname='t' and attname='d'", name))
					require.Equal(t, [][3]int{{1, 10, 0}, {2, 20, 0}, {3, 31, 0}, {5, 50, 0}}, issue31401Rows(t, ctx, db, "select id,v,0 from "+name+".t order by id"), "fatal recovery must roll back caller-local writes and preserve other committed DML")
					if master {
						require.Equal(t, [][3]int{{1, 10, 0}, {2, 20, 0}, {3, 31, 0}, {5, 50, 0}}, issue31401Rows(t, ctx, db, "select id,v,0 from "+name+".t force index(idx_v) where body='needle' order by id"))
					}
				} else {
					require.NoError(t, err)
					if mode != "borrowed" && !lineageMode {
						rows, err := conn.QueryContext(ctx, "select id,v,d from "+name+".t order by id")
						require.NoError(t, err)
						func() {
							defer rows.Close()
							var got [][3]int
							for rows.Next() {
								var row [3]int
								require.NoError(t, rows.Scan(&row[0], &row[1], &row[2]))
								got = append(got, row)
							}
							require.NoError(t, rows.Err())
							want := [][3]int{{1, 11, 7}, {3, 31, 7}, {4, 40, 7}, {5, 50, 7}}
							if mode == "no_change" {
								want = [][3]int{{1, 11, 7}, {3, 30, 7}, {4, 40, 7}, {6, 60, 7}}
							}
							require.Equal(t, want, got)
						}()
						terminal := "commit"
						if mode == "rollback" {
							terminal = "rollback"
						}
						_, err = conn.ExecContext(ctx, terminal)
						require.NoError(t, err)
					}
					if mode == "rollback" {
						require.Equal(t, [][3]int{{1, 10, 0}, {2, 20, 0}, {3, 31, 0}, {5, 50, 0}}, issue31401Rows(t, ctx, db, "select id,v,0 from "+name+".t order by id"))
					} else if lineageMode {
						want := [][3]int{{1, 10, 7}, {2, 20, 7}, {3, 31, 7}, {5, 50, 7}}
						if scalar {
							require.Equal(t, want, issue31401Rows(t, ctx, db, "select id,v,d from "+name+".t order by id"))
						} else {
							const filter = " where v>=10 order by id"
							require.Equal(t, want, issue31401Rows(t, ctx, db, "select id,v,d from "+name+".t ignore index(idx_v,uq)"+filter))
							require.Equal(t, want, issue31401Rows(t, ctx, db, "select id,v,d from "+name+".t force index(idx_v)"+filter))
						}
						if !lineageRemoved {
							require.Equal(t, [][3]int{{1, 10, 0}, {2, 20, 0}, {3, 30, 0}, {6, 60, 0}}, issue31401Rows(t, ctx, db, "select id,v,0 from "+name+".branch order by id"))
							execSQLRequire(t, ctx, db, "data branch create table "+name+".next_branch from "+name+".t")
							require.Equal(t, want, issue31401Rows(t, ctx, db, "select id,v,d from "+name+".next_branch order by id"))
						}
					} else if mode != "no_change" {
						indexHint := " force index(idx_v)"
						if scalar {
							indexHint = ""
						}
						predicate := " where v>=11"
						if master {
							predicate = " where body='needle'"
						}
						require.Equal(t, [][3]int{{1, 11, 7}, {3, 31, 7}, {4, 40, 7}, {5, 50, 7}}, issue31401Rows(t, ctx, db, "select id,v,d from "+name+".t"+indexHint+predicate+" order by id"))
					}
				}
				wantCopies := int32(2)
				if mode == "no_change" || mode == "retire_error" || mode == "late_lineage_error" || mode == "create_error" {
					wantCopies = 1
				}
				require.Equal(t, wantCopies, observer.copies.Load())
				wantRetired := int32(1)
				if mode == "no_change" || mode == "late_lineage_error" {
					wantRetired = 0
				}
				require.Equal(t, wantRetired, observer.retired.Load())
				if mode == "fk_grant" {
					require.Equal(t, 1, queryIssue277xxInt(t, ctx, db, "select count(*) from mo_catalog.mo_role_privs where role_name=? and privilege_name='select'", name))
					_, invalid := db.ExecContext(ctx, "insert into "+name+".t(id,v,pid) values(9,90,999)")
					requireIssue277xxForeignKeyError(t, invalid)
				}
				if mode == "late_lineage_error" {
					require.Zero(t, queryIssue277xxInt(t, ctx, db, "select count(*) from "+name+".guard"))
				}
				observer.hooksMu.Lock()
				observer.beforeRetire = nil
				observer.beforeRecreate = nil
				observer.beforeSourceDrop = nil
				observer.hooksMu.Unlock()
				if mode == "plugin" {
					require.True(t, taskPreserved.Load())
					require.Equal(t, 0, queryIssue277xxInt(t, ctx, db, "select count(*) from mo_catalog.mo_iscp_log where table_id=? and job_id=? and drop_at is null", sourceTableID, sourceJobID))
					require.Equal(t, 1, queryIssue277xxInt(t, ctx, db, "select count(*) from mo_catalog.mo_iscp_log where table_id=(select rel_id from mo_catalog.mo_tables where reldatabase=? and relname='t') and job_name='index_ft' and drop_at is null", name))
				}
				if failed {
					execSQLRequire(t, ctx, db, alterSQL)
				}
				require.Zero(t, queryIssue277xxInt(t, ctx, db, "select count(*) from mo_catalog.mo_tables where reldatabase=? and relname like 't_copy_%'", name))
			})
		}
	})
}

func (o *issue31401CopyObserver) Exec(ctx context.Context, q string, opts executor.Options) (executor.Result, error) {
	// Background SQL shares this observer with the test's hook updates. Snapshot
	// callbacks under the lock, then release it before callbacks issue nested SQL.
	o.hooksMu.RLock()
	beforeCreate, afterCopy, afterRetire := o.beforeCreate, o.afterCopy, o.afterRetire
	afterRefresh := o.afterRefresh
	beforeRetire, beforeRecreate, beforeSourceDrop := o.beforeRetire, o.beforeRecreate, o.beforeSourceDrop
	o.hooksMu.RUnlock()
	if beforeCreate != nil && strings.HasPrefix(strings.ToLower(q), "create table ") {
		if err := beforeCreate(ctx, q, opts); err != nil {
			return executor.Result{}, err
		}
	}
	copyOpt := opts.StatementOption().AlterCopyDedupOpt()
	copySQL := copyOpt != nil && strings.HasPrefix(strings.ToLower(q), "insert into")
	if copySQL {
		o.replicas.Store(copyOpt.TargetTableName, struct{}{})
	}
	var replica string
	if strings.HasPrefix(q, "drop table ") {
		o.replicas.Range(func(key, _ any) bool {
			name := key.(string)
			if !strings.Contains(q, "`"+name+"`") {
				return true
			}
			replica = name
			return false
		})
	}
	retiring := replica != ""
	if retiring {
		o.retired.Add(1)
		if beforeRetire != nil {
			if err := beforeRetire(ctx, replica, opts); err != nil {
				return executor.Result{}, err
			}
		}
	}
	if beforeRecreate != nil && o.retired.Load() == 1 && strings.HasPrefix(strings.ToLower(q), "create table ") {
		matched := false
		o.replicas.Range(func(name, _ any) bool {
			matched = strings.Contains(q, name.(string))
			return !matched
		})
		if matched {
			if err := beforeRecreate(); err != nil {
				return executor.Result{}, err
			}
		}
	}
	if beforeSourceDrop != nil && !retiring && strings.HasPrefix(q, "drop table ") && strings.HasSuffix(q, ".`t`") {
		if err := beforeSourceDrop(); err != nil {
			return executor.Result{}, err
		}
	}
	result, err := o.SQLExecutor.Exec(ctx, q, opts)
	if err == nil && afterRefresh != nil && strings.HasPrefix(q, "update ") && strings.Contains(q, " as dst join ") {
		o.refreshes.Add(1)
		if err = afterRefresh(); err != nil {
			result.Close()
			return executor.Result{}, err
		}
	}
	if err == nil && retiring && afterRetire != nil {
		if err = afterRetire(ctx); err != nil {
			result.Close()
			return executor.Result{}, err
		}
	}
	if err == nil && copySQL {
		n := o.copies.Add(1)
		if afterCopy != nil {
			if err = afterCopy(ctx, n); err != nil {
				result.Close()
				return executor.Result{}, err
			}
		}
	}
	return result, err
}

func issue31401Observe(t *testing.T, sid string) *issue31401CopyObserver {
	t.Helper()
	rt := moruntime.ServiceRuntime(sid)
	original, ok := rt.GetGlobalVariables(moruntime.InternalSQLExecutor)
	require.True(t, ok)
	o := &issue31401CopyObserver{SQLExecutor: original.(executor.SQLExecutor)}
	rt.SetGlobalVariables(moruntime.InternalSQLExecutor, o)
	t.Cleanup(func() { rt.SetGlobalVariables(moruntime.InternalSQLExecutor, original) })
	return o
}

func issue31401Rows(t *testing.T, ctx context.Context, db *sql.DB, q string) [][3]int {
	t.Helper()
	rows, err := db.QueryContext(ctx, q)
	require.NoError(t, err)
	defer rows.Close()
	var got [][3]int
	for rows.Next() {
		var row [3]int
		require.NoError(t, rows.Scan(&row[0], &row[1], &row[2]))
		got = append(got, row)
	}
	require.NoError(t, rows.Err())
	return got
}

func TestIssue31401AlterCopyPreservesCommittedUpdates(t *testing.T) {
	runID := time.Now().UnixNano()
	runAuthenticatedClusterTest(t, func(cluster embed.Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		for _, tc := range []struct {
			name, index, alter, projection string
			updatesDuringCopy              bool
			want                           [][3]int
		}{
			{
				name: "add", alter: "add column d int default 7", projection: "id,pad,d",
				updatesDuringCopy: true, want: [][3]int{{1, 13, 7}, {2, 20, 7}},
			},
			{
				name: "quiet_add", alter: "add column d int default 7", projection: "id,pad,d",
				want: [][3]int{{1, 13, 7}, {2, 20, 7}},
			},
			{
				name: "quiet_modify_indexed", index: ", key idx_pad(pad)",
				alter: "modify column pad bigint", projection: "id,pad,0",
				want: [][3]int{{1, 13, 0}, {2, 20, 0}},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
				defer cancel()
				db := openIssue277xxDB(t, cn.GetServiceConfig().CN.Frontend.Port)
				t.Cleanup(func() { require.NoError(t, db.Close()) })
				db.SetMaxOpenConns(2)
				name := fmt.Sprintf("issue31401_updates_%d_%s", runID, tc.name)
				table := name + ".t"
				// Clean up even if the client cannot tell whether CREATE committed.
				t.Cleanup(func() { require.NoError(t, cleanupIssue31401Databases(context.Background(), db, name)) })
				execSQLRequire(t, ctx, db, "create database "+name)
				execSQLRequire(t, ctx, db, "create table "+table+"(id int primary key, pad int"+tc.index+")")
				execSQLRequire(t, ctx, db, "insert into "+table+" values (1,10),(2,20)")
				// Keep the writer's TCP session checked out while the pool runs ALTER.
				writer, err := db.Conn(ctx)
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, writer.Close()) })
				update := func(phase string, sequence int) error {
					result, err := writer.ExecContext(ctx, "update "+table+" set pad=pad+1 where id=1")
					if err != nil {
						return fmt.Errorf("UPDATE %d %s: %w", sequence, phase, err)
					}
					rows, err := result.RowsAffected()
					if err != nil {
						return fmt.Errorf("UPDATE %d %s affected rows: %w", sequence, phase, err)
					}
					if rows != 1 {
						return fmt.Errorf("UPDATE %d %s affected %d rows, want 1", sequence, phase, rows)
					}
					return nil
				}
				const totalUpdates = 3
				beforeAlter := totalUpdates
				if tc.updatesDuringCopy {
					beforeAlter = 1
				}
				for sequence := 1; sequence <= beforeAlter; sequence++ {
					require.NoError(t, update("before ALTER", sequence))
				}
				observer := issue31401Observe(t, cn.ServiceID())
				var updatesAfterCopy atomic.Int32
				if tc.updatesDuringCopy {
					observer.hooksMu.Lock()
					observer.afterCopy = func(_ context.Context, generation int32) error {
						if generation != 1 {
							return nil
						}
						// Each autocommit UPDATE finishes before COPY can publish.
						for sequence := beforeAlter + 1; sequence <= totalUpdates; sequence++ {
							if err := update("after first COPY", sequence); err != nil {
								return err
							}
							updatesAfterCopy.Add(1)
						}
						return nil
					}
					observer.hooksMu.Unlock()
				}
				_, err = db.ExecContext(ctx, "alter table "+table+" "+tc.alter)
				copies, retired := observer.copies.Load(), observer.retired.Load()
				require.NoError(t, err, "first ALTER, copies=%d retired=%d", copies, retired)
				if tc.updatesDuringCopy {
					require.EqualValues(t, 2, updatesAfterCopy.Load(), "committed UPDATEs after first COPY, copies=%d retired=%d", copies, retired)
				} else {
					require.EqualValues(t, 1, copies, "quiet table COPY count")
					require.Zero(t, retired, "quiet table retired COPY count")
				}
				read := "select " + tc.projection + " from " + table
				require.Equal(t, tc.want, issue31401Rows(t, ctx, db, read+" order by id"),
					"published rows, copies=%d retired=%d", copies, retired)
				if tc.index != "" {
					var dataType string
					require.NoError(t, db.QueryRowContext(ctx, "select data_type from information_schema.columns "+
						"where table_schema=? and table_name='t' and column_name='pad'", name).Scan(&dataType))
					require.Equal(t, "bigint", dataType)
					require.Equal(t, tc.want, issue31401Rows(t, ctx, db, read+" force index (idx_pad) where pad between 10 and 20 order by id"))
				}
			})
		}
	})
}

func TestIssue31401AlterCopyWaitsForLoad(t *testing.T) {
	runAuthenticatedClusterTest(t, func(cluster embed.Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		t.Logf("embedded owner pid=%d config=%s/cn-0.toml data=%s", os.Getpid(), cn.GetServiceConfig().DataDir, cn.GetServiceConfig().DataDir)
		db := openIssue277xxDB(t, cn.GetServiceConfig().CN.Frontend.Port)
		defer db.Close()
		for _, tc := range []struct {
			name, definition, suffix string
			rollback, cancel         bool
		}{
			{name: "no_pk", definition: "id int,v int"},
			{name: "pk_indexes", definition: "id int primary key,v int,unique key uq(v),key idx_v(v)"},
			{name: "partition_allocator", definition: "id int auto_increment primary key,v int,key idx_v(v)", suffix: " auto_id_cache=1 partition by hash(id) partitions 2"},
			{name: "load_rollback", definition: "id int primary key,v int", rollback: true},
			{name: "cancel_wait", definition: "id int primary key,v int", cancel: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
				defer cancel()
				database := "issue31401_" + tc.name
				resetIssue277xxDatabase(t, ctx, db, database)
				defer func() {
					clean, stop := context.WithTimeout(context.Background(), 10*time.Second)
					defer stop()
					_, _ = db.ExecContext(clean, "drop database if exists "+database)
				}()
				execSQLRequire(t, ctx, db, "create table "+database+".t("+tc.definition+")"+tc.suffix)
				var sourceID uint64
				require.NoError(t, db.QueryRowContext(ctx, "select rel_id from mo_catalog.mo_tables where reldatabase=? and relname='t'", database).Scan(&sourceID))
				csv := filepath.Join(t.TempDir(), "two.csv")
				require.NoError(t, os.WriteFile(csv, []byte("1,10\n2,20\n"), 0600))
				load, err := db.Conn(ctx)
				require.NoError(t, err)
				defer load.Close()
				alter, err := db.Conn(ctx)
				require.NoError(t, err)
				defer alter.Close()
				connID := func(c *sql.Conn) uint32 {
					var id uint32
					require.NoError(t, c.QueryRowContext(ctx, "select connection_id()").Scan(&id))
					return id
				}
				loadID, alterID := connID(load), connID(alter)
				sm := cn.RawService().(interface {
					SessionMgr() *queryservice.SessionManager
				}).SessionMgr()
				belongs := func(actor []byte, id uint32) bool {
					return issue29715TxnBelongsToConnection(sm.GetAllSessions(), cn.ServiceID(), id, actor)
				}
				if tc.rollback {
					_, err = load.ExecContext(ctx, "begin")
					require.NoError(t, err)
					defer load.ExecContext(context.WithoutCancel(ctx), "rollback")
				}
				locked, release := make(chan struct{}), make(chan struct{})
				var first atomic.Bool
				var releaseOnce sync.Once
				unblock := func() { releaseOnce.Do(func() { close(release) }) }
				defer unblock()
				testingCtx := moruntime.MustGetTestingContext(cn.ServiceID())
				before, adjust := testingCtx.GetBeforeLockFunc(), testingCtx.GetAdjustLockResultFunc()
				testingCtx.SetBeforeLockFunc(func([]byte, uint64) {})
				defer testingCtx.SetBeforeLockFunc(before)
				testingCtx.SetAdjustLockResultFunc(func(actor []byte, id uint64, _ *pblock.Result) {
					if id == catalog.MO_TABLES_ID && belongs(actor, loadID) && first.CompareAndSwap(false, true) {
						close(locked)
						select {
						case <-release:
						case <-ctx.Done():
						}
					}
				})
				defer testingCtx.SetAdjustLockResultFunc(adjust)
				queued := make(chan struct{}, 1)
				restore := lockservice.SetWaiterEnqueuedHookForTest(func(id uint64, actor []byte, _ [][]byte) {
					if id == catalog.MO_TABLES_ID && belongs(actor, alterID) {
						select {
						case queued <- struct{}{}:
						default:
						}
					}
				})
				defer restore()
				observer := issue31401Observe(t, cn.ServiceID())
				loadDone, alterDone := make(chan error, 1), make(chan error, 1)
				alterCtx, stopAlter := context.WithCancel(ctx)
				defer stopAlter()
				loadJoined, alterStarted, alterJoined := false, false, false
				defer func() {
					unblock()
					stopAlter()
					cancel()
					if !loadJoined {
						<-loadDone
					}
					if alterStarted && !alterJoined {
						<-alterDone
					}
				}()
				go func() {
					_, e := load.ExecContext(ctx, fmt.Sprintf("load data infile '%s' into table %s.t", csv, database))
					if e == nil && tc.rollback {
						_, e = load.ExecContext(ctx, "rollback")
					}
					loadDone <- e
				}()
				select {
				case <-locked:
				case e := <-loadDone:
					loadJoined = true
					t.Fatalf("LOAD missed barrier: %v", e)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				alterStarted = true
				go func() {
					_, e := alter.ExecContext(alterCtx, "alter table "+database+".t add column d int default 7")
					alterDone <- e
				}()
				select {
				case <-queued:
				case e := <-alterDone:
					alterJoined = true
					t.Fatalf("ALTER bypassed LOAD: %v", e)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				if tc.cancel {
					_, err = db.ExecContext(ctx, fmt.Sprintf("kill query %d", alterID))
					require.NoError(t, err)
					err = <-alterDone
					alterJoined = true
					require.Error(t, err)
				}
				unblock()
				err = <-loadDone
				loadJoined = true
				require.NoError(t, err)
				if !alterJoined {
					err = <-alterDone
					alterJoined = true
					require.NoError(t, err, "the first ALTER must finish without external retry")
				}
				wantCopies, wantRetired := int32(2), int32(1)
				if tc.rollback || tc.cancel {
					wantCopies, wantRetired = 1, 0
				}
				require.Equal(t, wantCopies, observer.copies.Load())
				require.Equal(t, wantRetired, observer.retired.Load())
				if tc.cancel {
					execSQLRequire(t, ctx, db, "alter table "+database+".t add column d int default 7")
				}
				var want [][3]int
				if !tc.rollback {
					want = [][3]int{{1, 10, 7}, {2, 20, 7}}
				}
				require.Equal(t, want, issue31401Rows(t, ctx, db, "select id,v,d from "+database+".t order by id"))
				if strings.Contains(tc.definition, "idx_v") {
					require.Equal(t, [][3]int{{2, 20, 7}}, issue31401Rows(t, ctx, db, "select id,v,d from "+database+".t force index(idx_v) where v=20"))
				}
				if tc.name == "partition_allocator" {
					execSQLRequire(t, ctx, db, "insert into "+database+".t(v) values(30)")
					require.Equal(t, [][3]int{{3, 30, 7}}, issue31401Rows(t, ctx, db, "select id,v,d from "+database+".t where v=30"))
				}
				require.Zero(t, queryIssue277xxInt(t, ctx, db, "select count(*) from mo_catalog.mo_tables where reldatabase=? and relname like 't_copy_%'", database))
			})
		}
	})
}

func TestIssue32120AlterCopyWaitsForInsert(t *testing.T) {
	runAuthenticatedClusterTest(t, func(cluster embed.Cluster) {
		alterCN, err := cluster.GetCNService(0)
		require.NoError(t, err)
		writerCN, err := cluster.GetCNService(1)
		require.NoError(t, err)
		ddl := openIssue277xxDB(t, alterCN.GetServiceConfig().CN.Frontend.Port)
		defer ddl.Close()
		dml := openIssue277xxDB(t, writerCN.GetServiceConfig().CN.Frontend.Port)
		defer dml.Close()

		for _, tc := range []struct {
			name, indexes, alter, column, columnType, read string
			rows                                           [][3]int
		}{
			{
				name: "add", alter: "add column d int default 7", column: "d", columnType: "int",
				read: "select id,pad,d from %s order by id", rows: [][3]int{{1, 10, 7}, {2, 20, 7}, {3, 30, 7}},
			},
			{
				name: "modify_indexed", indexes: ", key idx_pad(pad)", alter: "modify column pad bigint",
				column: "pad", columnType: "bigint", read: "select id,pad,0 from %s force index (idx_pad) where pad between 10 and 30 order by id",
				rows: [][3]int{{1, 10, 0}, {2, 20, 0}, {3, 30, 0}},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
				defer cancel()
				dbName := "issue32120_" + tc.name
				table := dbName + ".t"
				resetIssue277xxDatabase(t, ctx, ddl, dbName)
				defer func() {
					clean, stop := context.WithTimeout(context.Background(), 10*time.Second)
					defer stop()
					_, _ = ddl.ExecContext(clean, "drop database if exists "+dbName)
				}()
				execSQLRequire(t, ctx, ddl, "create table "+table+"(id int primary key, pad int"+tc.indexes+")")
				execSQLRequire(t, ctx, ddl, "insert into "+table+" values(1,10),(2,20)")
				sourceID := queryIssue277xxInt(t, ctx, ddl,
					"select rel_id from mo_catalog.mo_tables where reldatabase=? and relname='t'", dbName)
				alterClient := alterCN.RawService().(cnservice.Service).GetTxnClient()
				testutils.WaitLogtailApplied(t, alterClient.GetLatestCommitTS(), writerCN)
				writer, err := dml.BeginTx(ctx, nil)
				require.NoError(t, err)
				defer writer.Rollback()
				_, err = writer.ExecContext(ctx, "insert into "+table+"(id,pad) values(3,30)")
				require.NoError(t, err)
				writerID := issue28934RequireExclusiveHolder(t, issue28934LockServices(cluster), uint64(sourceID))

				queued := make(chan struct{}, 1)
				restore := lockservice.SetWaiterEnqueuedHookForTest(func(tableID uint64, _ []byte, holderIDs [][]byte) {
					if tableID != catalog.MO_TABLES_ID {
						return
					}
					for _, holderID := range holderIDs {
						if bytes.Equal(holderID, writerID) {
							select {
							case queued <- struct{}{}:
							default:
							}
							return
						}
					}
				})
				defer restore()
				observer := issue31401Observe(t, alterCN.ServiceID())
				done := make(chan struct{})
				var alterErr error
				go func() {
					defer close(done)
					_, alterErr = ddl.ExecContext(ctx, "alter table "+table+" "+tc.alter)
				}()
				defer func() { cancel(); <-done }()
				select {
				case <-queued:
				case <-done:
					t.Fatalf("ALTER bypassed the writer: %v", alterErr)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				require.NoError(t, writer.Commit())
				<-done
				require.NoError(t, alterErr, "the first ALTER must finish after the writer commits")
				require.EqualValues(t, 2, observer.copies.Load())
				require.EqualValues(t, 1, observer.retired.Load())
				require.Equal(t, tc.rows, issue31401Rows(t, ctx, ddl, fmt.Sprintf(tc.read, table)))
				var dataType string
				require.NoError(t, ddl.QueryRowContext(ctx, "select data_type from information_schema.columns "+
					"where table_schema=? and table_name='t' and column_name=?", dbName, tc.column).Scan(&dataType))
				require.Equal(t, tc.columnType, dataType)
				require.Zero(t, queryIssue277xxInt(t, ctx, ddl,
					"select count(*) from mo_catalog.mo_tables where reldatabase=? and relname like 't_copy_%'", dbName))
			})
		}
	})
}

// waitIssue32120TNClockPast returns once the clock of every TN has read a
// physical time after ts. A TN stamps its commits from its clock, which never
// goes back, so every commit it stamps afterwards is after ts in physical time
// alone.
func waitIssue32120TNClockPast(t *testing.T, ctx context.Context, cluster embed.Cluster, ts int64) {
	t.Helper()
	tns := 0
	cluster.ForeachServices(func(op embed.ServiceOperator) bool {
		if op.ServiceType() != metadata.ServiceType_TN {
			return true
		}
		tns++
		clock := moruntime.ServiceRuntime(op.ServiceID()).Clock()
		for {
			now, _ := clock.Now()
			if now.PhysicalTime > ts {
				return true
			}
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(time.Microsecond):
			}
		}
	})
	require.NotZero(t, tns)
}

func TestIssue32120AlterCopyPreservesLateBranchDiff(t *testing.T) {
	runAuthenticatedClusterTest(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		alterCN, err := cluster.GetCNService(0)
		require.NoError(t, err)
		writerCN, err := cluster.GetCNService(1)
		require.NoError(t, err)
		ddl := openIssue277xxDB(t, alterCN.GetServiceConfig().CN.Frontend.Port)
		defer ddl.Close()
		dml := openIssue277xxDB(t, writerCN.GetServiceConfig().CN.Frontend.Port)
		defer dml.Close()

		const name = "issue32120_late_branch"
		const source = name + ".t"
		const branch = name + ".branch"
		resetIssue277xxDatabase(t, ctx, ddl, name)
		defer func() {
			clean, stop := context.WithTimeout(context.Background(), 10*time.Second)
			defer stop()
			_, _ = ddl.ExecContext(clean, "drop database if exists "+name)
		}()
		// The secondary index exercises broad publication admission.
		execSQLRequire(t, ctx, ddl, "create table "+source+"(id int primary key, v int, key idx_v(v))")
		execSQLRequire(t, ctx, ddl, "insert into "+source+" values(1,10),(2,20)")
		alterClient := alterCN.RawService().(cnservice.Service).GetTxnClient()
		testutils.WaitLogtailApplied(t, alterClient.GetLatestCommitTS(), writerCN)
		writer, err := dml.BeginTx(ctx, nil)
		require.NoError(t, err)
		defer writer.Rollback()
		_, err = writer.ExecContext(ctx, "insert into "+source+" values(3,30)")
		require.NoError(t, err)

		creating, prepared, publish := make(chan struct{}), make(chan struct{}), make(chan struct{})
		committed := make(chan timestamp.Timestamp, 1)
		observer := issue31401Observe(t, alterCN.ServiceID())
		observer.hooksMu.Lock()
		observer.beforeCreate = func(callCtx context.Context, query string, opts executor.Options) error {
			if observer.copies.Load() != 0 || !strings.HasPrefix(query, "CREATE TABLE `"+name+"`.`t_copy_") {
				return nil
			}
			close(creating)
			select {
			case commitTS := <-committed:
				// Make the first COPY read the INSERT while its saved lineage
				// cutoff still precedes the commit. Use the real workspace and
				// applied logtail to select a snapshot for that read.
				return opts.Txn().GetWorkspace().AdvanceSnapshot(callCtx, commitTS)
			case <-callCtx.Done():
				return callCtx.Err()
			}
		}
		observer.afterCopy = func(callCtx context.Context, generation int32) error {
			if generation != 1 {
				return nil
			}
			close(prepared)
			select {
			case <-publish:
				return nil
			case <-callCtx.Done():
				return callCtx.Err()
			}
		}
		observer.hooksMu.Unlock()
		done := make(chan struct{})
		var alterErr error
		go func() {
			defer close(done)
			_, alterErr = ddl.ExecContext(ctx, "alter table "+source+" add column d int")
		}()
		defer func() { cancel(); <-done }()
		await := func(phase <-chan struct{}) {
			t.Helper()
			select {
			case <-phase:
			case <-done:
				t.Fatalf("ALTER ended before the test barrier: %v", alterErr)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
		await(creating)
		// The branch is cut between the seed rows and the INSERT. The TN orders
		// every commit, so the latest commit seen before the writer commits
		// precedes the INSERT; one nanosecond later covers the seed rows whatever
		// their logical time. The latest commit the writer's CN reports after
		// the commit is not the INSERT's when a background transaction commits
		// on that CN meanwhile, and a cut just before it then holds the INSERT.
		branchTS := alterClient.GetLatestCommitTS().PhysicalTime + 1
		// MO_TS is a physical time: it falls before the INSERT only if the
		// INSERT commits at a later physical time, which an HLC that advances
		// only its logical part does not give.
		waitIssue32120TNClockPast(t, ctx, cluster, branchTS)
		require.NoError(t, writer.Commit())
		commitTS := writerCN.RawService().(cnservice.Service).GetTxnClient().GetLatestCommitTS()
		committed <- commitTS
		await(prepared)
		execSQLRequire(t, ctx, dml,
			fmt.Sprintf("data branch create table %s from %s {MO_TS = %d}", branch, source, branchTS))
		close(publish)
		<-done
		require.NoError(t, alterErr)
		require.Equal(t, 3, queryIssue277xxInt(t, ctx, ddl, "select count(*) from "+source))
		require.Equal(t, 2, queryIssue277xxInt(t, ctx, ddl, "select count(*) from "+branch))
		require.Equal(t, 1, queryIssue277xxInt(t, ctx, ddl, "data branch diff "+source+" against "+branch+" output count"))
	})
}

// An explicit reset keeps the previous allocator reservation from masking a
// wrong maximum computed from the COPY replica.
func TestIssue34727AlterCopyAutoIncrementMaximum(t *testing.T) {
	runAuthenticatedClusterTest(t, func(cluster embed.Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db := openIssue277xxDB(t, cn.GetServiceConfig().CN.Frontend.Port)
		t.Cleanup(func() { require.NoError(t, db.Close()) })
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		name := fmt.Sprintf("issue34727_%d", time.Now().UnixNano())
		t.Cleanup(func() { require.NoError(t, cleanupIssue31401Databases(context.Background(), db, name)) })
		execSQLRequire(t, ctx, db, "create database "+name)
		for _, tc := range []struct {
			name, typ, seed string
			next            uint64
		}{
			{"empty", "bigint", "", 1},
			{"negative", "bigint", "(-9,1),(-3,2)", 1},
			{"mixed", "int", "(-1,1),(42,2),(5,3)", 43},
			{"unsigned", "bigint unsigned", "(9223372036854775811,1),(2,2)", 9223372036854775812},
		} {
			t.Run(tc.name, func(t *testing.T) {
				table := name + ".t_" + tc.name
				execSQLRequire(t, ctx, db, "create table "+table+" (id "+tc.typ+" primary key auto_increment, v int) auto_id_cache=1")
				if tc.seed != "" {
					execSQLRequire(t, ctx, db, "insert into "+table+" values "+tc.seed)
				}
				execSQLRequire(t, ctx, db, "alter table "+table+" add column d int default 7, auto_increment=1, algorithm=copy")
				execSQLRequire(t, ctx, db, "insert into "+table+"(v) values(10)")
				var next uint64
				require.NoError(t, db.QueryRowContext(ctx, "select id from "+table+" where v=10").Scan(&next))
				require.Equal(t, tc.next, next)
			})
		}
	})
}

func TestAlterCopyRefreshCommittedKeys(t *testing.T) {
	runAuthenticatedClusterTest(t, func(cluster embed.Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db := openIssue277xxDB(t, cn.GetServiceConfig().CN.Frontend.Port)
		defer db.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
		defer cancel()
		writer, err := db.Conn(ctx)
		require.NoError(t, err)
		defer writer.Close()
		for _, tc := range []struct {
			name, index, extra string
			failure            error
		}{
			{name: "plain"},
			{name: "indexed", index: ",index ix(v)"},
			{name: "insert", extra: "insert into %s(id,v) values (4,40)"},
			{name: "delete", extra: "delete from %s where id=3"},
			{name: "error", index: ",index ix(v)", failure: errors.New("injected refresh failure")},
			{name: "cancel", index: ",index ix(v)", failure: context.Canceled},
		} {
			t.Run(tc.name, func(t *testing.T) {
				name := fmt.Sprintf("refresh_%s_%d", tc.name, time.Now().UnixNano())
				table := name + ".t"
				t.Cleanup(func() { require.NoError(t, cleanupIssue31401Databases(context.Background(), db, name)) })
				execSQLRequire(t, ctx, db, "create database "+name)
				execSQLRequire(t, ctx, db, "create table "+table+"(id int primary key auto_increment,v int"+tc.index+")")
				execSQLRequire(t, ctx, db, "insert into "+table+" values (1,10),(2,20),(3,30)")
				observer := issue31401Observe(t, cn.ServiceID())
				observer.hooksMu.Lock()
				observer.afterCopy = func(_ context.Context, n int32) error {
					if n != 1 {
						return nil
					}
					for _, q := range []string{"update %s set v=-v where id in (1,2)", "update %s set v=v-1 where id=1", tc.extra} {
						if q != "" {
							if _, err := writer.ExecContext(ctx, fmt.Sprintf(q, table)); err != nil {
								return err
							}
						}
					}
					return nil
				}
				observer.afterRefresh = func() error { return tc.failure }
				observer.hooksMu.Unlock()
				alter := "alter table " + table + " add column d int default 7"
				_, err := db.ExecContext(ctx, alter)
				want := [][3]int{{1, -11, 7}, {2, -20, 7}, {3, 30, 7}}
				if tc.failure != nil {
					require.Error(t, err)
					require.Equal(t, [][3]int{{1, -11, 0}, {2, -20, 0}, {3, 30, 0}}, issue31401Rows(t, ctx, db, "select id,v,0 from "+table+" order by id"))
					require.Zero(t, queryIssue277xxInt(t, ctx, db, "select count(*) from mo_catalog.mo_columns where att_database=? and att_relname='t' and attname='d'", name))
					require.Zero(t, queryIssue277xxInt(t, ctx, db, "select count(*) from mo_catalog.mo_tables where reldatabase=? and relname like 't_copy_%'", name))
				} else {
					require.NoError(t, err)
				}
				if tc.extra != "" {
					require.EqualValues(t, 2, observer.copies.Load())
					require.EqualValues(t, 1, observer.retired.Load())
					require.Zero(t, observer.refreshes.Load())
					if tc.name == "insert" {
						want = append(want, [3]int{4, 40, 7})
					} else {
						want = want[:2]
					}
				} else {
					require.EqualValues(t, 1, observer.copies.Load())
					require.Zero(t, observer.retired.Load())
					require.EqualValues(t, 1, observer.refreshes.Load())
				}
				if tc.failure != nil {
					execSQLRequire(t, ctx, db, alter)
				}
				require.Equal(t, want, issue31401Rows(t, ctx, db, "select id,v,d from "+table+" order by id"))
				if tc.index != "" {
					require.Equal(t, want[:2], issue31401Rows(t, ctx, db, "select id,v,d from "+table+" force index(ix) where v<0 order by id"))
					require.Zero(t, queryIssue277xxInt(t, ctx, db, "select count(*) from "+table+" force index(ix) where v in (10,20)"))
				}
				execSQLRequire(t, ctx, db, "insert into "+table+"(v) values(90)")
				require.Equal(t, 1, queryIssue277xxInt(t, ctx, db, "select count(*) from "+table+" where v=90 and d=7 and id>3"))
			})
		}
	})
}

func TestAlterCopyRefreshMixedKeys(t *testing.T) {
	runAuthenticatedClusterTest(t, func(cluster embed.Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		other, err := cluster.GetCNService(1)
		require.NoError(t, err)
		db := openIssue277xxDB(t, cn.GetServiceConfig().CN.Frontend.Port)
		defer db.Close()
		writer := openIssue277xxDB(t, other.GetServiceConfig().CN.Frontend.Port)
		defer writer.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
		defer cancel()
		name := fmt.Sprintf("refresh_mixed_%d", time.Now().UnixNano())
		table := name + ".t"
		execSQLRequire(t, ctx, db, "create database "+name)
		defer func() { require.NoError(t, cleanupIssue31401Databases(context.Background(), db, name)) }()
		execSQLRequire(t, ctx, db, "create table "+table+"(id int primary key auto_increment,v int,index ix(v))")
		// Exercise a private replica backed by multiple workspace objects.
		execSQLRequire(t, ctx, db, "insert into "+table+" select result,result from generate_series(1,1000000) g")
		waitForAuthCatalogReplay(t, ctx, cluster)
		observer := issue31401Observe(t, cn.ServiceID())
		observer.hooksMu.Lock()
		observer.afterCopy = func(_ context.Context, n int32) error {
			if n != 1 {
				return nil
			}
			if _, err := writer.ExecContext(ctx, "update "+table+" set v=-1 where id=1"); err != nil {
				return err
			}
			_, err := writer.ExecContext(ctx, "insert into "+table+" values(-1,-2)")
			return err
		}
		observer.hooksMu.Unlock()
		execSQLRequire(t, ctx, db, "alter table "+table+" add column d int default 7")
		require.EqualValues(t, 2, observer.copies.Load())
		require.EqualValues(t, 1, observer.retired.Load())
		require.Equal(t, 1000001, queryIssue277xxInt(t, ctx, db, "select count(*) from "+table))
		require.Equal(t, 1000001, queryIssue277xxInt(t, ctx, db, "select count(distinct id) from "+table+
			" where d=7 and ((id between 1 and 1000000 and v=if(id=1,-1,id)) or (id=-1 and v=-2))"))
		require.Equal(t, [][3]int{{-1, -2, 7}, {1, -1, 7}}, issue31401Rows(t, ctx, db, "select id,v,d from "+table+" force index(ix) where v<0 order by id"))
	})
}
