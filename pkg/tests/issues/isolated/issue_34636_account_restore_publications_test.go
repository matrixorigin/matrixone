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
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/stretchr/testify/require"
)

func TestIssue34636AccountRestorePublications(t *testing.T) {
	cluster := startAccountLockCluster(t, 2, lockservice.Config{}, lockservice.Config{})

	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	cnIndex := make(map[*sql.DB]int)
	open := func(t *testing.T, index int, user string) *sql.DB {
		t.Helper()
		cn, err := cluster.GetCNService(index)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("%s:111@tcp(127.0.0.1:%d)/", user, cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, db.Close()) })
		cnIndex[db] = index
		return db
	}
	sys := open(t, 0, "dump")
	for _, db := range []*sql.DB{sys, open(t, 1, "dump")} {
		require.Eventually(t, func() bool {
			var count int
			return db.QueryRowContext(ctx, "select count(*) from mo_catalog.mo_account").Scan(&count) == nil
		}, 15*time.Second, 100*time.Millisecond)
	}

	exec := func(t *testing.T, db *sql.DB, query string) {
		t.Helper()
		_, err := db.ExecContext(ctx, query)
		require.NoError(t, err, query)
		writer := cnIndex[db]
		waitAccountLockCommit(t, cluster, writer, 1-writer)
	}
	account := func(t *testing.T, name string, cn int) *sql.DB {
		t.Helper()
		exec(t, sys, "create account "+name+" admin_name 'admin' identified by '111'")
		return open(t, cn, name+"#admin#accountadmin")
	}
	value := func(t *testing.T, db *sql.DB, table string, want int) {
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
	status := func(t *testing.T, db *sql.DB, sub string, want int) {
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
	publication := func(t *testing.T, db *sql.DB, publisher string, wantTables, wantAccounts string) uint64 {
		t.Helper()
		var pubID, dbID, creatorID, adminID uint64
		var count int
		var tables, accounts string
		require.NoError(t, sys.QueryRowContext(ctx, "select count(*), coalesce(max(database_id), 0), coalesce(max(table_list), ''), coalesce(max(account_list), ''), coalesce(max(creator), 0) from mo_catalog.mo_pubs where account_name = ? and pub_name = 'p'", publisher).Scan(&count, &pubID, &tables, &accounts, &creatorID))
		require.Equal(t, 1, count, publisher)
		require.NoError(t, db.QueryRowContext(ctx, "select dat_id from mo_catalog.mo_database where datname = 'd'").Scan(&dbID))
		require.Equal(t, dbID, pubID)
		require.NoError(t, db.QueryRowContext(ctx, "select user_id from mo_catalog.mo_user where user_name = 'admin'").Scan(&adminID))
		require.Equal(t, adminID, creatorID)
		require.Equal(t, wantTables, tables)
		require.Equal(t, wantAccounts, accounts)
		return pubID
	}

	for _, variant := range []string{"snapshot", "pitr", "self_pitr", "cluster_snapshot"} {
		t.Run(variant, func(t *testing.T) {
			pubName, subName := "pub_34636_"+variant, "sub_34636_"+variant
			pub, sub := account(t, pubName, 0), account(t, subName, 1)
			exec(t, pub, "create database d")
			exec(t, pub, "create table d.t(id int primary key)")
			exec(t, pub, "insert into d.t values (1)")
			exec(t, pub, "create publication p database d account "+subName)
			exec(t, pub, "create publication q database d query (select id from t where id < 5) account "+subName)
			exec(t, sub, "create database sd from "+pubName+" publication p")
			exec(t, sub, "create database sq from "+pubName+" publication q")
			value(t, sub, "sd.t", 1)
			value(t, sub, "sq.q", 1)

			restore, restorer := "", sys
			switch variant {
			case "pitr", "self_pitr":
				policy := "pitr_34636_" + variant
				if variant == "self_pitr" {
					exec(t, pub, "create pitr "+policy+" for account range 1 'h'")
					restorer = pub
				} else {
					exec(t, sys, "create pitr "+policy+" for account "+pubName+" range 1 'h'")
				}
				point := time.Now().Truncate(time.Second).Add(time.Second)
				time.Sleep(time.Until(point.Add(time.Millisecond)))
				if variant == "self_pitr" {
					restore = fmt.Sprintf("restore from pitr %s '%s'", policy, point.Format(time.DateTime))
				} else {
					restore = fmt.Sprintf("restore account %s from pitr %s '%s'", pubName, policy, point.Format(time.DateTime))
				}
			case "snapshot":
				exec(t, sys, "create snapshot sp_34636 for account "+pubName)
				restore = "restore account " + pubName + "{snapshot='sp_34636'}"
			case "cluster_snapshot":
				exec(t, sys, "create snapshot cs_34636 for cluster")
				restore = "restore account " + pubName + "{snapshot='cs_34636'}"
			}
			exec(t, pub, "update d.t set id = 9")
			exec(t, pub, "drop publication p")
			exec(t, pub, "drop publication q")
			exec(t, restorer, restore)
			value(t, pub, "d.t", 1)
			dbID := publication(t, pub, pubName, "*", subName)
			var queryDBID uint64
			var scope int
			require.NoError(t, sys.QueryRowContext(ctx,
				"select database_id, scope_kind from mo_catalog.mo_pubs where account_name = ? and pub_name = 'q'",
				pubName).Scan(&queryDBID, &scope))
			require.Equal(t, dbID, queryDBID)
			require.Equal(t, int(pubsub.PublicationScopeQuery), scope)
			status(t, sub, "sd", 0)
			status(t, sub, "sq", 0)
			value(t, sub, "sd.t", 1)
			value(t, sub, "sq.q", 1)
		})
	}

	t.Run("database identity and authorization", func(t *testing.T) {
		const publisher, other, a, b = "pub_34636_scope", "pub_34636_other", "sub_34636_a", "sub_34636_b"
		pub, otherPub := account(t, publisher, 0), account(t, other, 0)
		subA, subB := account(t, a, 1), account(t, b, 1)
		for _, db := range []*sql.DB{pub, otherPub} {
			exec(t, db, "create database d")
			exec(t, db, "create table d.t(id int primary key)")
		}
		exec(t, pub, "insert into d.t values (1)")
		exec(t, pub, "create table d.private_t(id int primary key)")
		exec(t, pub, "insert into d.private_t values (5)")
		exec(t, pub, "create publication p database d table t account "+a)
		exec(t, subA, "create database sd from "+publisher+" publication p")
		exec(t, otherPub, "insert into d.t values (8)")
		exec(t, otherPub, "create publication p database d account "+b)
		exec(t, subB, "create database sd_other from "+other+" publication p")
		otherID := publication(t, otherPub, other, "*", b)
		exec(t, sys, "create snapshot scope_34636 for account "+publisher)

		exec(t, pub, "drop publication p")
		exec(t, pub, "drop database d")
		exec(t, pub, "create database d")
		exec(t, pub, "create table d.t(id int primary key)")
		exec(t, pub, "insert into d.t values (9)")
		exec(t, pub, "create table d.private_t(id int primary key)")
		exec(t, pub, "insert into d.private_t values (7)")
		exec(t, pub, "create publication p database d account "+a+", "+b)
		exec(t, subB, "create database sd_b from "+publisher+" publication p")
		priorID := publication(t, pub, publisher, "*", a+","+b)
		value(t, subB, "sd_b.t", 9)
		value(t, subB, "sd_b.private_t", 7)

		for range 2 {
			exec(t, sys, "restore account "+publisher+"{snapshot='scope_34636'}")
			value(t, pub, "d.t", 1)
			restoredID := publication(t, pub, publisher, "t", a)
			require.NotEqual(t, priorID, restoredID)
			priorID = restoredID
			status(t, subA, "sd", 0)
			value(t, subA, "sd.t", 1)
			_, err := subA.ExecContext(ctx, "select id from sd.private_t")
			require.Error(t, err)
			status(t, subB, "sd_b", 1)
			_, err = subB.ExecContext(ctx, "select id from sd_b.t")
			require.Error(t, err)
			require.Equal(t, otherID, publication(t, otherPub, other, "*", b))
			status(t, subB, "sd_other", 0)
			value(t, subB, "sd_other.t", 8)
		}

		exec(t, subA, "drop database sd")
		exec(t, sys, "restore account "+publisher+"{snapshot='scope_34636'}")
		var count int
		require.NoError(t, subA.QueryRowContext(ctx, "select count(*) from information_schema.schemata where schema_name = 'sd'").Scan(&count))
		require.Zero(t, count)

		exec(t, pub, "alter publication p account "+b)
		exec(t, pub, "update d.t set id = 9")
		exec(t, sys, "drop account "+a)
		account(t, a, 1)
		priorID = publication(t, pub, publisher, "t", b)
		_, err := sys.ExecContext(ctx, "restore account "+publisher+"{snapshot='scope_34636'}")
		require.ErrorContains(t, err, "cannot restore publication")
		value(t, pub, "d.t", 9)
		require.Equal(t, priorID, publication(t, pub, publisher, "t", b))
		status(t, subB, "sd_b", 0)
		value(t, subB, "sd_b.t", 9)

		exec(t, sys, "drop account "+publisher)
		_, err = sys.ExecContext(ctx, "restore account "+publisher+"{snapshot='scope_34636'}")
		require.ErrorContains(t, err, "publisher account identity changed")
		require.NoError(t, sys.QueryRowContext(ctx, "select count(*) from mo_catalog.mo_account where account_name = ?", publisher).Scan(&count))
		require.Zero(t, count)
	})
}
