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

package isolated

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/stretchr/testify/require"
)

func TestIssue34636AccountRestorePublications(t *testing.T) {
	cluster, err := embed.StartTestCluster(embed.WithCNCount(2), embed.WithPreStart(func(service embed.ServiceOperator) {
		if service.ServiceType() == metadata.ServiceType_CN {
			service.Adjust(func(config *embed.ServiceConfig) { config.CN.Frontend.SkipCheckUser = false })
		}
	}))
	if cluster != nil {
		t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	}
	require.NoError(t, err)

	// Bootstrap and each restore scenario own their SQL deadline. A slow
	// snapshot or PITR must not consume the authorization case's budget.
	const sqlTimeout = 4 * time.Minute
	publisherCN, err := cluster.GetCNService(0)
	require.NoError(t, err)
	subscriberCN, err := cluster.GetCNService(1)
	require.NoError(t, err)
	open := func(t *testing.T, cn embed.ServiceOperator, user string) *sql.DB {
		t.Helper()
		db, err := sql.Open("mysql", fmt.Sprintf("%s:111@tcp(127.0.0.1:%d)/", user, cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, db.Close()) })
		return db
	}
	sys := open(t, publisherCN, "dump")
	func() {
		ctx, cancel := context.WithTimeout(t.Context(), sqlTimeout)
		defer cancel()
		require.NoError(t, waitSystemBootstrap(ctx, sys))
		require.NoError(t, waitSystemBootstrap(ctx, open(t, subscriberCN, "dump")))
	}()

	exec := func(t *testing.T, ctx context.Context, db *sql.DB, query string) {
		t.Helper()
		execSQLRequire(t, ctx, db, query)
	}
	account := func(t *testing.T, ctx context.Context, name string, cn embed.ServiceOperator) *sql.DB {
		t.Helper()
		exec(t, ctx, sys, "create account "+name+" admin_name 'admin' identified by '111'")
		if cn == subscriberCN {
			waitCrossCN(t, publisherCN, subscriberCN)
		}
		return open(t, cn, name+"#admin#accountadmin")
	}
	value := func(t *testing.T, ctx context.Context, db *sql.DB, table string, want int) {
		t.Helper()
		rows, err := db.QueryContext(ctx, "select id from "+table+" order by id")
		require.NoError(t, err)
		defer rows.Close()
		require.True(t, rows.Next())
		var id int
		require.NoError(t, rows.Scan(&id))
		require.Equal(t, want, id)
		require.False(t, rows.Next())
		require.NoError(t, rows.Err())
	}
	status := func(t *testing.T, ctx context.Context, db *sql.DB, sub string, want int) {
		t.Helper()
		rows, err := db.QueryContext(ctx, "show subscriptions all")
		require.NoError(t, err)
		defer rows.Close()
		matches := 0
		for rows.Next() {
			var pub, publisher, database, tables, pubTime, comment, subName, subTime sql.NullString
			var got int
			require.NoError(t, rows.Scan(&pub, &publisher, &database, &tables, &pubTime, &comment, &subName, &subTime, &got))
			if subName.Valid && subName.String == sub {
				require.Equal(t, want, got, sub)
				matches++
			}
		}
		require.NoError(t, rows.Err())
		require.Equal(t, 1, matches, sub)
	}
	publication := func(t *testing.T, ctx context.Context, db *sql.DB, publisher string, wantTables, wantAccounts string) uint64 {
		t.Helper()
		var pubID, dbID uint64
		var count int
		var tables, accounts string
		require.NoError(t, sys.QueryRowContext(ctx, "select count(*), coalesce(max(database_id), 0), coalesce(max(table_list), ''), coalesce(max(account_list), '') from mo_catalog.mo_pubs where account_name = ? and pub_name = 'p'", publisher).Scan(&count, &pubID, &tables, &accounts))
		require.Equal(t, 1, count, publisher)
		require.NoError(t, db.QueryRowContext(ctx, "select dat_id from mo_catalog.mo_database where datname = 'd'").Scan(&dbID))
		require.Equal(t, dbID, pubID)
		require.Equal(t, wantTables, tables)
		require.Equal(t, wantAccounts, accounts)
		return pubID
	}

	// Only publishers are restored. Distinct aliases and values expose cross-publisher reads.
	const subName = "sub_34636_restore"
	setupCtx, cancelSetup := context.WithTimeout(t.Context(), sqlTimeout)
	sub := account(t, setupCtx, subName, subscriberCN)
	cancelSetup()
	for i, variant := range []string{"snapshot", "pitr", "self_pitr", "cluster_snapshot"} {
		t.Run(variant, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), sqlTimeout)
			defer cancel()
			pubName := "pub_34636_" + variant
			pub := account(t, ctx, pubName, publisherCN)
			sd, sq := "sd_"+variant, "sq_"+variant
			initial := i + 1
			exec(t, ctx, pub, "create database d")
			exec(t, ctx, pub, "create table d.t(id int primary key)")
			exec(t, ctx, pub, fmt.Sprintf("insert into d.t values (%d)", initial))
			exec(t, ctx, pub, "create publication p database d account "+subName)
			waitCrossCN(t, publisherCN, subscriberCN)
			exec(t, ctx, sub, "create database "+sd+" from "+pubName+" publication p")
			waitCrossCN(t, subscriberCN, publisherCN)
			value(t, ctx, sub, sd+".t", initial)
			exec(t, ctx, pub, "create publication q database d query (select id + 100 as id from t) account "+subName)
			waitCrossCN(t, publisherCN, subscriberCN)
			exec(t, ctx, sub, "create database "+sq+" from "+pubName+" publication q")
			waitCrossCN(t, subscriberCN, publisherCN)
			value(t, ctx, sub, sq+".q", initial+100)

			restore, restorer := "", sys
			switch variant {
			case "pitr", "self_pitr":
				policy := "pitr_34636_" + variant
				if variant == "self_pitr" {
					exec(t, ctx, pub, "create pitr "+policy+" for account range 1 'h'")
					restorer = pub
				} else {
					exec(t, ctx, sys, "create pitr "+policy+" for account "+pubName+" range 1 'h'")
				}
				point := time.Now().Truncate(time.Second).Add(time.Second)
				time.Sleep(time.Until(point.Add(time.Millisecond)))
				if variant == "self_pitr" {
					restore = fmt.Sprintf("restore from pitr %s '%s'", policy, point.Format(time.DateTime))
				} else {
					restore = fmt.Sprintf("restore account %s from pitr %s '%s'", pubName, policy, point.Format(time.DateTime))
				}
			case "snapshot":
				exec(t, ctx, sys, "create snapshot sp_34636 for account "+pubName)
				restore = "restore account " + pubName + "{snapshot='sp_34636'}"
			case "cluster_snapshot":
				exec(t, ctx, sys, "create snapshot cs_34636 for cluster")
				restore = "restore account " + pubName + "{snapshot='cs_34636'}"
			}
			exec(t, ctx, pub, "update d.t set id = 9")
			waitCrossCN(t, publisherCN, subscriberCN)
			value(t, ctx, sub, sq+".q", 109)
			if variant == "snapshot" {
				currentID := publication(t, ctx, pub, pubName, "*", subName)
				for _, barrier := range []string{"restore-before-view-metadata-lifecycle", "drop_database_after_table"} {
					t.Run("kill/"+barrier, func(t *testing.T) {
						killIssue34636Restore(t, ctx, sys, restore, barrier)
						waitCrossCN(t, publisherCN, subscriberCN)
						require.Equal(t, currentID, publication(t, ctx, pub, pubName, "*", subName))
						value(t, ctx, pub, "d.t", 9)
						status(t, ctx, sub, sd, 0)
						value(t, ctx, sub, sd+".t", 9)
					})
				}
			}
			exec(t, ctx, pub, "drop publication p")
			exec(t, ctx, pub, "drop publication q")
			waitCrossCN(t, publisherCN, subscriberCN)
			status(t, ctx, sub, sq, int(pubsub.SubStatusDeleted))
			var id int
			require.Error(t, sub.QueryRowContext(ctx, "select id from "+sq+".q").Scan(&id))
			exec(t, ctx, restorer, restore)
			waitCrossCN(t, publisherCN, subscriberCN)
			value(t, ctx, pub, "d.t", initial)
			publication(t, ctx, pub, pubName, "*", subName)
			status(t, ctx, sub, sd, 0)
			value(t, ctx, sub, sd+".t", initial)
			status(t, ctx, sub, sq, int(pubsub.SubStatusNormal))
			value(t, ctx, sub, sq+".q", initial+100)
		})
	}

	t.Run("database identity and authorization", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), sqlTimeout)
		defer cancel()
		const publisher, other, a, b = "pub_34636_scope", "pub_34636_other", "sub_34636_a", "sub_34636_b"
		pub, otherPub := account(t, ctx, publisher, publisherCN), account(t, ctx, other, publisherCN)
		subA, subB := account(t, ctx, a, subscriberCN), account(t, ctx, b, subscriberCN)
		for _, db := range []*sql.DB{pub, otherPub} {
			exec(t, ctx, db, "create database d")
			exec(t, ctx, db, "create table d.t(id int primary key)")
		}
		exec(t, ctx, pub, "insert into d.t values (1)")
		exec(t, ctx, pub, "create table d.private_t(id int primary key)")
		exec(t, ctx, pub, "insert into d.private_t values (5)")
		exec(t, ctx, pub, "create publication p database d table t account "+a)
		waitCrossCN(t, publisherCN, subscriberCN)
		exec(t, ctx, subA, "create database sd from "+publisher+" publication p")
		waitCrossCN(t, subscriberCN, publisherCN)
		exec(t, ctx, otherPub, "insert into d.t values (8)")
		exec(t, ctx, otherPub, "create publication p database d account "+b)
		waitCrossCN(t, publisherCN, subscriberCN)
		exec(t, ctx, subB, "create database sd_other from "+other+" publication p")
		waitCrossCN(t, subscriberCN, publisherCN)
		otherID := publication(t, ctx, otherPub, other, "*", b)
		exec(t, ctx, sys, "create snapshot scope_34636 for account "+publisher)
		exec(t, ctx, sys, "create snapshot missing_publisher_34636 for cluster")

		exec(t, ctx, pub, "drop publication p")
		exec(t, ctx, pub, "drop database d")
		exec(t, ctx, pub, "create database d")
		exec(t, ctx, pub, "create table d.t(id int primary key)")
		exec(t, ctx, pub, "insert into d.t values (9)")
		exec(t, ctx, pub, "create table d.private_t(id int primary key)")
		exec(t, ctx, pub, "insert into d.private_t values (7)")
		exec(t, ctx, pub, "create publication p database d account "+a+", "+b)
		waitCrossCN(t, publisherCN, subscriberCN)
		exec(t, ctx, subB, "create database sd_b from "+publisher+" publication p")
		waitCrossCN(t, subscriberCN, publisherCN)
		priorID := publication(t, ctx, pub, publisher, "*", a+","+b)
		value(t, ctx, subB, "sd_b.t", 9)
		value(t, ctx, subB, "sd_b.private_t", 7)

		for range 2 {
			exec(t, ctx, sys, "restore account "+publisher+"{snapshot='scope_34636'}")
			waitCrossCN(t, publisherCN, subscriberCN)
			value(t, ctx, pub, "d.t", 1)
			restoredID := publication(t, ctx, pub, publisher, "t", a)
			require.NotEqual(t, priorID, restoredID)
			priorID = restoredID
			status(t, ctx, subA, "sd", 0)
			value(t, ctx, subA, "sd.t", 1)
			_, err := subA.ExecContext(ctx, "select id from sd.private_t")
			require.Error(t, err)
			status(t, ctx, subB, "sd_b", 1)
			_, err = subB.ExecContext(ctx, "select id from sd_b.t")
			require.Error(t, err)
			require.Equal(t, otherID, publication(t, ctx, otherPub, other, "*", b))
			status(t, ctx, subB, "sd_other", 0)
			value(t, ctx, subB, "sd_other.t", 8)
		}

		exec(t, ctx, subA, "drop database sd")
		waitCrossCN(t, subscriberCN, publisherCN)
		exec(t, ctx, sys, "restore account "+publisher+"{snapshot='scope_34636'}")
		waitCrossCN(t, publisherCN, subscriberCN)
		var count int
		require.NoError(t, subA.QueryRowContext(ctx, "select count(*) from information_schema.schemata where schema_name = 'sd'").Scan(&count))
		require.Zero(t, count)

		exec(t, ctx, pub, "alter publication p account "+b)
		exec(t, ctx, pub, "update d.t set id = 9")
		waitCrossCN(t, publisherCN, subscriberCN)
		exec(t, ctx, sys, "drop account "+a)
		account(t, ctx, a, subscriberCN)
		priorID = publication(t, ctx, pub, publisher, "t", b)
		_, err := sys.ExecContext(ctx, "restore account "+publisher+"{snapshot='scope_34636'}")
		require.ErrorContains(t, err, "cannot restore publication")
		value(t, ctx, pub, "d.t", 9)
		require.Equal(t, priorID, publication(t, ctx, pub, publisher, "t", b))
		status(t, ctx, subB, "sd_b", 0)
		value(t, ctx, subB, "sd_b.t", 9)

		// Use a cluster snapshot for the absent-publisher check. A sys-held
		// account snapshot now prevents standalone deletion of its publisher.
		exec(t, ctx, sys, "drop snapshot scope_34636")
		exec(t, ctx, sys, "drop account "+publisher)
		_, err = sys.ExecContext(ctx, "restore account "+publisher+"{snapshot='missing_publisher_34636'}")
		require.ErrorContains(t, err, "publisher account identity changed")
		require.NoError(t, sys.QueryRowContext(ctx, "select count(*) from mo_catalog.mo_account where account_name = ?", publisher).Scan(&count))
		require.Zero(t, count)
		exec(t, ctx, sys, "drop snapshot missing_publisher_34636")
	})
}

// Cancel the SQL request while it is blocked at an observed server barrier.
// The caller then checks catalog and data state from independent connections.
func killIssue34636Restore(t *testing.T, parent context.Context, sys *sql.DB, restore, barrier string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, 20*time.Second)
	defer cancel()
	conn, err := sys.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()
	var connectionID uint64
	require.NoError(t, conn.QueryRowContext(ctx, "select connection_id()").Scan(&connectionID))

	if fault.Enable() {
		defer fault.Disable()
	}
	waiters := barrier + "-issue34636-waiters"
	require.NoError(t, fault.AddFaultPoint(ctx, barrier, ":::", "wait", 0, "", false))
	defer fault.RemoveFaultPoint(context.Background(), barrier)
	require.NoError(t, fault.AddFaultPoint(ctx, waiters, ":::", "getwaiters", 0, barrier, false))
	defer fault.RemoveFaultPoint(context.Background(), waiters)

	done := make(chan error, 1)
	go func() {
		_, err := conn.ExecContext(ctx, restore)
		done <- err
	}()
	defer cancel()
	waitForRestoreBarrier(t, ctx, waiters, done)
	_, err = sys.ExecContext(ctx, fmt.Sprintf("kill query %d", connectionID))
	require.NoError(t, err)
	select {
	case err := <-done:
		require.Error(t, err)
		require.NoError(t, ctx.Err(), "server cancellation must precede the client deadline")
	case <-ctx.Done():
		t.Fatalf("KILL QUERY did not stop restore at %s", barrier)
	}
}
