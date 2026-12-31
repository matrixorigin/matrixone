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
	"fmt"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

func TestIssue26118DatabaseCopiesPreserveHashIdentifiers(t *testing.T) {
	embed.RunBaseClusterTests(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
		defer cancel()

		cn := testutils.RequireCN(t, c, 0)
		port := cn.GetServiceConfig().CN.Frontend.Port
		db := testutils.OpenMySQL(t, fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", port))
		defer db.Close()
		testutils.RequireExec(t, ctx, db, "set role moadmin")

		const (
			sourceDB    = "issue#26118#source"
			branchDB    = "issue_26118_branch"
			cloneDB     = "issue_26118_clone"
			prefixDB    = "##issue_26118_prefix"
			prefixClone = "issue_26118_prefix_clone"
			roleName    = "issue_26118_view_role"
			userName    = "issue_26118_view_user"
		)
		for _, name := range []string{branchDB, cloneDB, prefixClone, prefixDB, sourceDB} {
			testutils.RequireExec(t, ctx, db, "drop database if exists `"+name+"`")
		}
		testutils.RequireExec(t, ctx, db, "drop user if exists "+userName)
		testutils.RequireExec(t, ctx, db, "drop role if exists "+roleName)
		defer func() {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cleanupCancel()
			testutils.RequireExec(t, cleanupCtx, db, "drop user if exists "+userName)
			testutils.RequireExec(t, cleanupCtx, db, "drop role if exists "+roleName)
			for _, name := range []string{branchDB, cloneDB, prefixClone, prefixDB, sourceDB} {
				testutils.RequireExec(t, cleanupCtx, db, "drop database if exists `"+name+"`")
			}
		}()

		testutils.RequireExec(t, ctx, db, "create database `"+sourceDB+"`")
		testutils.RequireExec(t, ctx, db, "create table `"+sourceDB+"`.`parent#p` (id int primary key, note varchar(32))")
		testutils.RequireExec(t, ctx, db, "create table `"+sourceDB+"`.`child#c` (id int primary key, parent_id int, constraint `fk#parent` foreign key (parent_id) references `"+sourceDB+"`.`parent#p`(id))")
		testutils.RequireExec(t, ctx, db, "insert into `"+sourceDB+"`.`parent#p` values (1, 'one'), (2, 'two')")
		testutils.RequireExec(t, ctx, db, "insert into `"+sourceDB+"`.`child#c` values (10, 1), (20, 2)")
		testutils.RequireExec(t, ctx, db, "create view `"+sourceDB+"`.`view#1` as select id, note from `"+sourceDB+"`.`parent#p`")
		testutils.RequireExec(t, ctx, db, "create view `"+sourceDB+"`.`view#2` as select id, note from `"+sourceDB+"`.`view#1`")
		testutils.RequireExec(t, ctx, db, "create role "+roleName)
		testutils.RequireExec(t, ctx, db, "create user "+userName+" identified by '111' default role "+roleName)
		testutils.RequireExec(t, ctx, db, "grant "+roleName+" to "+userName)
		testutils.RequireExec(t, ctx, db, "grant connect on account * to "+roleName)
		testutils.RequireExec(t, ctx, db, "grant select on view `"+sourceDB+"`.`view#2` to "+roleName)

		userDB := testutils.OpenMySQL(t, fmt.Sprintf(
			userName+":111@tcp(127.0.0.1:%d)/", port))
		defer userDB.Close()
		var count int
		require.NoError(t, userDB.QueryRowContext(ctx,
			"select count(*) from `"+sourceDB+"`.`view#2`").Scan(&count))
		require.Equal(t, 2, count)

		testutils.RequireExec(t, ctx, db, "data branch create database `"+branchDB+"` from `"+sourceDB+"`")
		testutils.RequireExec(t, ctx, db, "create database `"+cloneDB+"` clone `"+sourceDB+"`")

		for _, destination := range []string{branchDB, cloneDB} {
			require.NoError(t, db.QueryRowContext(ctx,
				"select count(*) from `"+destination+"`.`child#c` c join `"+destination+"`.`parent#p` p on c.parent_id = p.id").Scan(&count))
			require.Equal(t, 2, count)
			require.NoError(t, db.QueryRowContext(ctx,
				"select count(*) from `"+destination+"`.`view#2`").Scan(&count))
			require.Equal(t, 2, count)
			require.NoError(t, db.QueryRowContext(ctx,
				"select count(*) from mo_catalog.mo_foreign_keys where db_name = '"+destination+"' and table_name = 'child#c' and refer_table_name = 'parent#p'").Scan(&count))
			require.Equal(t, 1, count)
		}

		testutils.RequireExec(t, ctx, db, "create database `"+prefixDB+"`")
		testutils.RequireExec(t, ctx, db, "create table `"+prefixDB+"`.`base` (id int primary key)")
		testutils.RequireExec(t, ctx, db, "insert into `"+prefixDB+"`.`base` values (1)")
		testutils.RequireExec(t, ctx, db, "create view `"+prefixDB+"`.`v` as select * from `"+prefixDB+"`.`base`")
		testutils.RequireExec(t, ctx, db, "create database `"+prefixClone+"` clone `"+prefixDB+"`")
		require.NoError(t, db.QueryRowContext(ctx,
			"select count(*) from `"+prefixClone+"`.`v`").Scan(&count))
		require.Equal(t, 1, count)
	})
}
