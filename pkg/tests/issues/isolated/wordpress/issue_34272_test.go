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

package wordpress

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	mysql "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

func TestWordPressOptionsDDLAndIndexes34272(t *testing.T) {
	cluster, err := embed.StartTestCluster(embed.WithCNCount(1), embed.WithDataPath(t.TempDir()))
	if cluster != nil {
		t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	}
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()

	cn, err := cluster.GetCNService(0)
	require.NoError(t, err)
	db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })

	schema := strings.ToLower(testutils.GetDatabaseName(t))
	_, err = conn.ExecContext(ctx, "create database "+schema)
	require.NoError(t, err)
	t.Cleanup(func() {
		cleanupCtx, done := context.WithTimeout(context.Background(), 15*time.Second)
		defer done()
		_, err := conn.ExecContext(cleanupCtx, "drop database "+schema)
		require.NoError(t, err)
	})
	_, err = conn.ExecContext(ctx, "use "+schema)
	require.NoError(t, err)

	const ddl = `CREATE TABLE c_wp_20_options (
  option_id bigint(20) unsigned NOT NULL auto_increment,
  option_name varchar(191) NOT NULL default '',
  option_value longtext NOT NULL,
  autoload varchar(20) NOT NULL default 'yes',
  PRIMARY KEY (option_id),
  UNIQUE KEY option_name (option_name),
  KEY autoload (autoload)
) DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci`
	_, err = conn.ExecContext(ctx, ddl)
	require.NoError(t, err, ddl)

	_, err = conn.ExecContext(ctx, `INSERT INTO c_wp_20_options (option_name, option_value)
VALUES ('siteurl', 'https://example.test'), ('home', 'https://example.test')`)
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, `INSERT INTO c_wp_20_options (option_value) VALUES ('defaulted')`)
	require.NoError(t, err)

	var id uint64
	var name, value, autoload string
	err = conn.QueryRowContext(ctx, `SELECT option_id, option_name, option_value, autoload
FROM c_wp_20_options WHERE option_id = 3`).Scan(&id, &name, &value, &autoload)
	require.NoError(t, err)
	require.Equal(t, uint64(3), id)
	require.Equal(t, "", name)
	require.Equal(t, "defaulted", value)
	require.Equal(t, "yes", autoload)

	_, err = conn.ExecContext(ctx, `INSERT INTO c_wp_20_options (option_name, option_value)
VALUES ('siteurl', 'duplicate')`)
	require.Error(t, err)
	var mysqlErr *mysql.MySQLError
	require.ErrorAs(t, err, &mysqlErr)
	require.Equal(t, uint16(1062), mysqlErr.Number)

	queryNames := func(query string) []string {
		t.Helper()
		rows, err := conn.QueryContext(ctx, query)
		require.NoError(t, err)
		defer func() { require.NoError(t, rows.Close()) }()
		var got []string
		for rows.Next() {
			var optionName string
			require.NoError(t, rows.Scan(&optionName))
			got = append(got, optionName)
		}
		require.NoError(t, rows.Err())
		return got
	}

	for _, tc := range []struct {
		query string
		index string
	}{
		{
			query: `SELECT option_value FROM c_wp_20_options FORCE INDEX (option_name)
WHERE option_name = 'siteurl'`,
			index: "option_name",
		},
		{
			query: `SELECT option_name FROM c_wp_20_options FORCE INDEX (autoload)
WHERE autoload = 'yes' ORDER BY option_name`,
			index: "autoload",
		},
	} {
		plan, err := testutils.QueryText(ctx, conn, "EXPLAIN "+tc.query)
		require.NoError(t, err)
		require.Contains(t, plan, "Index Table Scan on c_wp_20_options."+tc.index)

		switch tc.index {
		case "option_name":
			var got string
			require.NoError(t, conn.QueryRowContext(ctx, tc.query).Scan(&got))
			require.Equal(t, "https://example.test", got)
		case "autoload":
			require.Equal(t, []string{"", "home", "siteurl"}, queryNames(tc.query))
		}
	}

	_, err = conn.ExecContext(ctx, `UPDATE c_wp_20_options SET autoload = 'no' WHERE option_name = 'home'`)
	require.NoError(t, err)
	require.Equal(t, []string{"", "siteurl"}, queryNames(`SELECT option_name FROM c_wp_20_options FORCE INDEX (autoload)
WHERE autoload = 'yes' ORDER BY option_name`))
}
