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

package sqlintegration

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/stretchr/testify/require"
)

func TestUnicodeCollationConsumerContract(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()

		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		schema := "unicode_collation_29601"
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		db.SetMaxOpenConns(1)
		defer db.Close()
		defer cleanupSQLIntegration(t, cn, "drop database if exists "+schema)

		exec := func(statement string) {
			t.Helper()
			execSQLRequire(t, ctx, db, statement)
		}
		queryStrings := func(statement string) []string {
			t.Helper()
			rows, queryErr := db.QueryContext(ctx, statement)
			require.NoError(t, queryErr, statement)
			defer rows.Close()
			var values []string
			for rows.Next() {
				var value string
				require.NoError(t, rows.Scan(&value))
				values = append(values, value)
			}
			require.NoError(t, rows.Err())
			return values
		}
		queryCount := func(statement string) int {
			t.Helper()
			var value int
			require.NoError(t, db.QueryRowContext(ctx, statement).Scan(&value), statement)
			return value
		}
		queryColumnCollation := func(table, column string) (string, string) {
			t.Helper()
			var charset, collation sql.NullString
			require.NoError(t, db.QueryRowContext(ctx,
				"select character_set_name, collation_name from information_schema.columns "+
					"where table_schema=? and table_name=? and column_name=?",
				schema, table, column).Scan(&charset, &collation))
			require.True(t, charset.Valid, "character_set_name must be exposed for %s.%s", table, column)
			require.True(t, collation.Valid, "collation_name must be exposed for %s.%s", table, column)
			return charset.String, collation.String
		}
		queryShowColumnField := func(table, column, field string) sql.NullString {
			t.Helper()
			rows, err := db.QueryContext(ctx, "show full columns from `"+table+"`")
			require.NoError(t, err)
			defer rows.Close()

			columnNames, err := rows.Columns()
			require.NoError(t, err)
			fieldIndex, valueIndex := -1, -1
			for i, name := range columnNames {
				switch name {
				case "Field":
					fieldIndex = i
				case field:
					valueIndex = i
				}
			}
			require.NotEqual(t, -1, fieldIndex)
			require.NotEqual(t, -1, valueIndex)

			asString := func(value any) string {
				switch value := value.(type) {
				case string:
					return value
				case []byte:
					return string(value)
				default:
					return ""
				}
			}
			for rows.Next() {
				values := make([]any, len(columnNames))
				dest := make([]any, len(values))
				for i := range values {
					dest[i] = &values[i]
				}
				require.NoError(t, rows.Scan(dest...))
				if asString(values[fieldIndex]) == column {
					require.NoError(t, rows.Err())
					value := sql.NullString{String: asString(values[valueIndex])}
					if values[valueIndex] != nil {
						value.Valid = true
					}
					return value
				}
			}
			require.NoError(t, rows.Err())
			t.Fatalf("column %s.%s was not returned by SHOW FULL COLUMNS", table, column)
			return sql.NullString{}
		}
		queryShowColumnCollation := func(table, column string) sql.NullString {
			return queryShowColumnField(table, column, "Collation")
		}

		exec("drop database if exists " + schema)
		exec("create database " + schema)
		exec("use " + schema)
		// Native Unicode primary-key bytes are not yet canonicalized by the
		// storage dedup/lock paths. Reject both single- and composite-key
		// definitions instead of allowing collation-equivalent values to commit.
		_, err = db.ExecContext(ctx, "create table pk_rejected (s varchar(64) collate utf8mb4_unicode_ci primary key)")
		require.Error(t, err)
		_, err = db.ExecContext(ctx, "create table composite_pk_rejected (s varchar(64) collate utf8mb4_unicode_ci, n int, primary key (s, n))")
		require.Error(t, err)
		exec("create table unique_native_allowed (id int primary key, s varchar(64) collate utf8mb4_unicode_ci, v int, unique key uk_s (s))")
		exec("insert into unique_native_allowed values (1, 'Alpha', 10)")
		_, err = db.ExecContext(ctx, "insert into unique_native_allowed values (2, 'alpha', 20)")
		require.Error(t, err)
		require.Equal(t, 1, queryCount("select count(*) from unique_native_allowed"))
		// The duplicate probe and the hidden unique-index lock must use the same
		// UCA key for ODKU and INSERT IGNORE as the plain insert path.
		exec("insert into unique_native_allowed values (2, 'Alpha ', 30) on duplicate key update v=values(v)")
		require.Equal(t, 30, queryCount("select v from unique_native_allowed where id=1"))
		exec("insert ignore into unique_native_allowed values (3, 'ALPHA', 40)")
		require.Equal(t, 1, queryCount("select count(*) from unique_native_allowed"))
		// UPDATE and DELETE must maintain the same canonical hidden key as
		// INSERT.  After moving the existing row away from alpha, that key can
		// be inserted again; deleting it must then release the beta key.
		exec("update unique_native_allowed set s='Beta' where id=1")
		exec("insert into unique_native_allowed values (4, 'alpha', 50)")
		exec("delete from unique_native_allowed where id=4")
		_, err = db.ExecContext(ctx, "insert into unique_native_allowed values (5, 'BETA ', 60)")
		require.Error(t, err)
		exec("replace into unique_native_allowed values (6, 'beta', 70)")
		require.Equal(t, 1, queryCount("select count(*) from unique_native_allowed where id=6"))
		require.Equal(t, 0, queryCount("select count(*) from unique_native_allowed where id=1"))
		// A parent UPDATE with ON UPDATE CASCADE must lock the same canonical
		// V1 key as the child-side FK probe, rather than the raw Unicode value.
		exec("create table update_fk_parent (id int primary key, s varchar(64) collate utf8mb4_unicode_ci, unique key uk_s (s))")
		exec("create table update_fk_child (id int primary key, parent_s varchar(64) collate utf8mb4_unicode_ci, unique key uk_parent_s (parent_s), foreign key (parent_s) references update_fk_parent(s) on update cascade)")
		exec("insert into update_fk_parent values (1, 'Alpha')")
		exec("insert into update_fk_child values (1, 'alpha')")
		exec("update update_fk_parent set s='Beta' where id=1")
		require.Equal(t, 1, queryCount("select count(*) from update_fk_child where parent_s='beta'"))
		// REPLACE must preserve the original parent value used by a foreign-key
		// action.  The hidden V1 key is an opaque binary key and must not be
		// reused as the old user-visible collation value.
		exec("create table replace_fk_parent (id int primary key, s varchar(64) collate utf8mb4_unicode_ci, unique key uk_s (s))")
		exec("create table replace_fk_child (id int primary key, parent_s varchar(64) collate utf8mb4_unicode_ci, foreign key (parent_s) references replace_fk_parent(s))")
		exec("insert into replace_fk_parent values (1, 'Alpha')")
		exec("insert into replace_fk_child values (1, 'alpha')")
		_, err = db.ExecContext(ctx, "replace into replace_fk_parent values (2, 'ALPHA')")
		require.Error(t, err)
		require.Equal(t, 1, queryCount("select count(*) from replace_fk_parent where id=1"))
		require.Equal(t, 1, queryCount("select count(*) from replace_fk_child where parent_s='ALPHA'"))
		exec("create table unique_utf8_native_allowed (id int primary key, s varchar(64) character set utf8 collate utf8_unicode_ci, unique key uk_s (s))")
		exec("insert into unique_utf8_native_allowed values (1, 'Alpha')")
		_, err = db.ExecContext(ctx, "insert into unique_utf8_native_allowed values (2, 'alpha')")
		require.Error(t, err)
		// Existing-table index mutation remains fail-closed while the migration
		// and backfill contract for versioned keys is not implemented.
		_, err = db.ExecContext(ctx, "create index idx_v on unique_native_allowed (v)")
		require.Error(t, err)
		_, err = db.ExecContext(ctx, "create unique index uk_s2 on unique_native_allowed (s)")
		require.Error(t, err)
		_, err = db.ExecContext(ctx, "alter table unique_native_allowed add index idx_v2 (v)")
		require.Error(t, err)
		_, err = db.ExecContext(ctx, "alter table unique_native_allowed drop index uk_s")
		require.Error(t, err)
		_, err = db.ExecContext(ctx, "drop index uk_s on unique_native_allowed")
		require.Error(t, err)
		_, err = db.ExecContext(ctx, "alter table unique_native_allowed drop column s")
		require.Error(t, err)
		_, err = db.ExecContext(ctx, "alter table unique_native_allowed modify s varchar(64)")
		require.Error(t, err)
		_, err = db.ExecContext(ctx, "alter table unique_native_allowed change s s varchar(64)")
		require.Error(t, err)
		require.Equal(t, 1, queryCount("select count(*) from unique_native_allowed"))

		exec("create table unique_native_composite (id int primary key, s varchar(64) collate utf8mb4_unicode_ci, n int, unique key uk_sn (s,n))")
		exec("insert into unique_native_composite values (1, 'Alpha', 1), (2, 'alpha', 2), (3, null, 1), (4, null, 1)")
		_, err = db.ExecContext(ctx, "insert into unique_native_composite values (5, 'ALPHA ', 1)")
		require.Error(t, err)
		require.Equal(t, 4, queryCount("select count(*) from unique_native_composite"))
		exec("replace into unique_native_composite values (5, 'ALPHA ', 1)")
		require.Equal(t, 1, queryCount("select count(*) from unique_native_composite where id=5"))
		require.Equal(t, 0, queryCount("select count(*) from unique_native_composite where id=1"))
		exec("create table unique_index_rejected (id int primary key, s varchar(64) collate utf8mb4_unicode_ci)")
		_, err = db.ExecContext(ctx, "create unique index uk_s on unique_index_rejected (s)")
		require.Error(t, err)
		exec("create table unique_alter_rejected (id int primary key, s varchar(64) collate utf8mb4_unicode_ci)")
		_, err = db.ExecContext(ctx, "alter table unique_alter_rejected add unique index uk_s (s)")
		require.Error(t, err)
		exec("create table unique_change_rejected (id int primary key, s varchar(64), unique key uk_s (s))")
		_, err = db.ExecContext(ctx, "alter table unique_change_rejected modify s varchar(64) collate utf8mb4_unicode_ci")
		require.Error(t, err)
		exec("create table unique_legacy_allowed (id int primary key, s varchar(64), unique key uk_s (s))")

		exec("create table words (id int primary key, s varchar(64) collate utf8mb4_unicode_ci)")
		exec("insert into words values (1,'Z'),(2,'a'),(3,'A'),(4,'b')")
		charset, collation := queryColumnCollation("words", "s")
		require.Equal(t, "utf8mb4", charset)
		require.Equal(t, "utf8mb4_unicode_ci", collation)
		showCollation := queryShowColumnCollation("words", "s")
		require.True(t, showCollation.Valid)
		require.Equal(t, "utf8mb4_unicode_ci", showCollation.String)

		// Keep the complete SHOW FULL COLUMNS metadata contract aligned with
		// information_schema.COLUMNS. String and ENUM columns expose their
		// collations, while numeric columns remain NULL; ENUM literal case must
		// survive the metadata formatting path unchanged.
		exec("create table show_full_columns_meta_probe(id int primary key,name varchar(100),amount decimal(10,2),choice enum('MiXeD','ABC'))")
		_, metaCollation := queryColumnCollation("show_full_columns_meta_probe", "name")
		showCollation = queryShowColumnCollation("show_full_columns_meta_probe", "name")
		require.True(t, showCollation.Valid)
		require.Equal(t, metaCollation, showCollation.String)
		require.False(t, queryShowColumnCollation("show_full_columns_meta_probe", "id").Valid)
		require.False(t, queryShowColumnCollation("show_full_columns_meta_probe", "amount").Valid)
		enumCharset, enumCollation := queryColumnCollation("show_full_columns_meta_probe", "choice")
		require.Equal(t, "utf8mb4", enumCharset)
		require.Equal(t, "utf8mb4_general_ci", enumCollation)
		showCollation = queryShowColumnCollation("show_full_columns_meta_probe", "choice")
		require.True(t, showCollation.Valid)
		require.Equal(t, enumCollation, showCollation.String)
		require.Equal(t, "enum('MiXeD','ABC')", queryShowColumnField("show_full_columns_meta_probe", "choice", "Type").String)
		require.Equal(t, 2, queryCount("select count(*) from words where lower(s)='a'"))
		// Conditional and ordered string expressions must carry the native
		// Unicode revision through their rebuilt result type. Ordinary NULLs are
		// ignorable, while weak literals must not replace the native domain.
		require.Equal(t, 2, queryCount("select count(*) from words where coalesce(s,'x')='a'"))
		require.Equal(t, 0, queryCount("select count(*) from words where coalesce('x',s)='a'"))
		require.Equal(t, 2, queryCount("select count(*) from words where coalesce(s,null)='a'"))
		require.Equal(t, 3, queryCount("select count(*) from words where case when id=1 then 'a' else s end='a'"))
		require.Equal(t, 2, queryCount("select count(*) from words where case when id=1 then null else s end='a'"))
		require.Equal(t, 3, queryCount("select count(*) from words where if(id=1,s,'a')='a'"))
		require.Equal(t, 2, queryCount("select count(*) from words where if(id=1,null,s)='a'"))
		// Typed NULL retains its static collation source. A native COLLATE keeps
		// these mixed-width expressions valid, but a revision-zero SQL CAST and
		// the native column have equal implicit priority and must be rejected.
		for _, expression := range []string{
			"coalesce(s,%s)",
			"case when id=1 then %s else s end",
			"if(id=1,%s,s)",
		} {
			query := "select count(*) from words where " + expression + "='a'"
			native := fmt.Sprintf(query, "cast(null as varchar(1)) collate utf8mb4_unicode_ci")
			require.Equal(t, 2, queryCount(native), native)

			legacy := fmt.Sprintf(query, "cast(null as varchar(1))")
			var count int
			queryErr := db.QueryRowContext(ctx, legacy).Scan(&count)
			var sqlErr *mysql.MySQLError
			require.ErrorAs(t, queryErr, &sqlErr, legacy)
			require.Equal(t, uint16(1267), sqlErr.Number, legacy)
		}
		require.Equal(t, 2, queryCount("select count(*) from words where least(s,'z')='a'"))
		require.Equal(t, 2, queryCount("select count(*) from words where greatest(s,'0')='a'"))
		require.Equal(t, 2, queryCount("select count(*) from words where repeat(s,1)='a'"))
		require.Equal(t, []string{"2", "3"}, queryStrings("select id from words where s='a' order by id"))
		require.Equal(t, []string{"2", "3"}, queryStrings("select id from words where s in ('a','zz') order by id"))
		require.Equal(t, []string{"1", "4"}, queryStrings("select id from words where s not in ('a','zz') order by id"))
		require.Equal(t, []string{"3", "1", "1", "2"}, queryStrings("select dense_rank() over (order by s) from words order by id"))
		require.Equal(t, []string{"1", "2", "2", "1"}, queryStrings("select count(*) over (partition by s) from words order by id"))
		require.Equal(t, 3, queryCount("select count(*) from (select s from words group by s) grouped"))
		require.Equal(t, []string{"a", "A", "b", "Z"}, queryStrings("select s from words order by s,id"))
		require.Equal(t, []string{"a", "A"}, queryStrings("select s from words order by s,id limit 2"))

		// Legacy CHAR keeps its historical byte-order tie behavior. TopN must
		// agree with the full ORDER BY prefix even though scalar CHAR equality
		// ignores trailing spaces.
		exec("create table chars (id int primary key, s char(8) collate utf8mb4_bin)")
		exec("insert into chars values (1,'a '),(2,'a'),(3,'b')")
		require.Equal(t, []string{"2", "1", "3"}, queryStrings("select id from chars order by s,id"))
		require.Equal(t, []string{"2"}, queryStrings("select id from chars order by s,id limit 1"))

		var original, serialized string
		require.NoError(t, db.QueryRowContext(ctx,
			"select hex(s), hex(serial_extract(serial(s),0 as varchar(64))) from words where id=4",
		).Scan(&original, &serialized))
		require.Equal(t, "62", original)
		require.Equal(t, original, serialized)

		exec("create table show_full_columns_controls (b binary(4), v varbinary(4), bl blob, n int, txt varchar(20) collate utf8mb4_bin)")
		require.False(t, queryShowColumnCollation("show_full_columns_controls", "b").Valid)
		require.False(t, queryShowColumnCollation("show_full_columns_controls", "v").Valid)
		require.False(t, queryShowColumnCollation("show_full_columns_controls", "bl").Valid)
		require.False(t, queryShowColumnCollation("show_full_columns_controls", "n").Valid)
		showCollation = queryShowColumnCollation("show_full_columns_controls", "txt")
		require.True(t, showCollation.Valid)
		require.Equal(t, "utf8mb4_bin", showCollation.String)

		exec("create table utf8mb3_write (s varchar(64) character set utf8mb3 collate utf8_unicode_ci)")
		charset, collation = queryColumnCollation("utf8mb3_write", "s")
		require.Equal(t, "utf8", charset)
		require.Equal(t, "utf8_unicode_ci", collation)
		showCollation = queryShowColumnCollation("utf8mb3_write", "s")
		require.True(t, showCollation.Valid)
		require.Equal(t, "utf8_unicode_ci", showCollation.String)
		_, err = db.ExecContext(ctx, "insert into utf8mb3_write values ('😀')")
		require.Error(t, err)
		_, err = db.ExecContext(ctx, "insert into utf8mb3_write values (unhex('30fbc130ffff20'))")
		require.Error(t, err)

		// Issue #34272: WordPress wp_options DDL combines a utf8mb4_unicode_ci
		// UNIQUE KEY with a regular secondary KEY on a Unicode-collated column.
		exec(`CREATE TABLE c_wp_20_options (
			option_id bigint(20) unsigned NOT NULL auto_increment,
			option_name varchar(191) NOT NULL default '',
			option_value longtext NOT NULL,
			autoload varchar(20) NOT NULL default 'yes',
			PRIMARY KEY (option_id),
			UNIQUE KEY option_name (option_name),
			KEY autoload (autoload)
		) DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci`)

		// SHOW CREATE TABLE and CREATE TABLE ... LIKE preserve the mixed
		// V1 unique + regular secondary index contract.
		var shownName, shownDDL string
		require.NoError(t, db.QueryRowContext(ctx, "show create table c_wp_20_options").Scan(&shownName, &shownDDL))
		require.Equal(t, "c_wp_20_options", shownName)
		require.Contains(t, shownDDL, "UNIQUE KEY `option_name`")
		require.Contains(t, shownDDL, "KEY `autoload`")
		exec("create table c_wp_20_options_like like c_wp_20_options")

		// INSERT enforces UCA400 uniqueness on option_name (case, accent,
		// trailing space) while maintaining the autoload secondary index.
		exec("insert into c_wp_20_options (option_name, option_value, autoload) values ('SiteURL', 'https://a.example', 'yes'), ('café', 'coffee', 'no')")
		_, err = db.ExecContext(ctx, "insert into c_wp_20_options (option_name, option_value, autoload) values ('siteurl', 'https://dup.example', 'yes')")
		require.Error(t, err)
		_, err = db.ExecContext(ctx, "insert into c_wp_20_options (option_name, option_value, autoload) values ('cafe', 'dup', 'no')")
		require.Error(t, err)
		_, err = db.ExecContext(ctx, "insert into c_wp_20_options (option_name, option_value, autoload) values ('SiteURL ', 'https://pad.example', 'yes')")
		require.Error(t, err)
		require.Equal(t, 2, queryCount("select count(*) from c_wp_20_options"))

		// SELECT on both option_name and autoload preserves case-insensitive
		// utf8mb4_unicode_ci semantics (not corrupted by binary secondary index).
		require.Equal(t, []string{"https://a.example"}, queryStrings("select option_value from c_wp_20_options where option_name = 'siteurl'"))
		require.Equal(t, []string{"https://a.example"}, queryStrings("select option_value from c_wp_20_options where option_name = 'SITEURL '"))
		require.Equal(t, []string{"SiteURL"}, queryStrings("select option_name from c_wp_20_options where autoload = 'yes'"))
		require.Equal(t, []string{"SiteURL"}, queryStrings("select option_name from c_wp_20_options where autoload = 'YES'"))
		require.Equal(t, []string{"café"}, queryStrings("select option_name from c_wp_20_options where autoload = 'NO '"))

		// INSERT IGNORE skips UCA400 duplicate cleanly.
		exec("insert ignore into c_wp_20_options (option_name, option_value, autoload) values ('SITEURL', 'ignored', 'no'), ('blogname', 'My Blog', 'yes')")
		require.Equal(t, 3, queryCount("select count(*) from c_wp_20_options"))
		require.Equal(t, []string{"https://a.example"}, queryStrings("select option_value from c_wp_20_options where option_name = 'siteurl'"))

		// ON DUPLICATE KEY UPDATE updates option_value and autoload cleanly.
		exec("insert into c_wp_20_options (option_name, option_value, autoload) values ('siteurl', 'https://b.example', 'auto') on duplicate key update option_value = values(option_value), autoload = values(autoload)")
		require.Equal(t, 3, queryCount("select count(*) from c_wp_20_options"))
		require.Equal(t, []string{"https://b.example"}, queryStrings("select option_value from c_wp_20_options where option_name = 'SiteURL'"))
		require.Equal(t, []string{"SiteURL"}, queryStrings("select option_name from c_wp_20_options where autoload = 'AUTO'"))
		require.Equal(t, []string{"blogname"}, queryStrings("select option_name from c_wp_20_options where autoload = 'YES'"))

		// REPLACE INTO replaces conflicting Unicode unique row both with an
		// explicit autoload value and with the omitted DEFAULT 'yes'.
		exec("replace into c_wp_20_options (option_name, option_value, autoload) values ('CAFE', 'espresso', 'on')")
		require.Equal(t, 3, queryCount("select count(*) from c_wp_20_options"))
		require.Equal(t, []string{"espresso"}, queryStrings("select option_value from c_wp_20_options where option_name = 'café'"))
		require.Equal(t, []string{"CAFE"}, queryStrings("select option_name from c_wp_20_options where autoload = 'ON'"))
		exec("replace into c_wp_20_options (option_name, option_value) values ('BLOGNAME', 'Renamed Blog')")
		require.Equal(t, 3, queryCount("select count(*) from c_wp_20_options"))
		require.Equal(t, []string{"Renamed Blog"}, queryStrings("select option_value from c_wp_20_options where option_name = 'blogname'"))
		require.Equal(t, []string{"BLOGNAME"}, queryStrings("select option_name from c_wp_20_options where autoload = 'YES'"))

		// UPDATE: option_value only, autoload only, option_name only, and both.
		exec("update c_wp_20_options set option_value = 'https://c.example' where option_name = 'siteurl'")
		require.Equal(t, []string{"https://c.example"}, queryStrings("select option_value from c_wp_20_options where option_name = 'SITEURL'"))
		exec("update c_wp_20_options set autoload = 'off' where option_name = 'siteurl'")
		require.Equal(t, []string{"SiteURL"}, queryStrings("select option_name from c_wp_20_options where autoload = 'OFF'"))
		require.Equal(t, 0, queryCount("select count(*) from c_wp_20_options where autoload = 'AUTO'"))
		exec("update c_wp_20_options set option_name = 'home', autoload = 'yes' where option_name = 'SITEURL'")
		require.Equal(t, 0, queryCount("select count(*) from c_wp_20_options where option_name = 'siteurl'"))
		require.Equal(t, []string{"BLOGNAME", "home"}, queryStrings("select option_name from c_wp_20_options where autoload = 'YES' order by option_name"))
		// Re-inserting freed option_name succeeds after UPDATE moved it.
		exec("insert into c_wp_20_options (option_name, option_value, autoload) values ('siteurl', 'https://new.example', 'no')")
		require.Equal(t, 4, queryCount("select count(*) from c_wp_20_options"))

		// DELETE removes both unique and secondary index rows cleanly.
		exec("delete from c_wp_20_options where option_name = 'HOME'")
		require.Equal(t, 3, queryCount("select count(*) from c_wp_20_options"))
		require.Equal(t, []string{"BLOGNAME"}, queryStrings("select option_name from c_wp_20_options where autoload = 'YES'"))
		exec("insert into c_wp_20_options (option_name, option_value, autoload) values ('Home', 'https://home.example', 'yes')")
		require.Equal(t, 4, queryCount("select count(*) from c_wp_20_options"))

		// Allowed non-index ALTER TABLE works; index mutations stay fail-closed.
		exec("alter table c_wp_20_options comment = 'wordpress options'")
		exec("alter table c_wp_20_options add column extra int default 0")
		require.Equal(t, 4, queryCount("select count(*) from c_wp_20_options"))
		_, err = db.ExecContext(ctx, "alter table c_wp_20_options add index idx_extra (extra)")
		require.Error(t, err)
		_, err = db.ExecContext(ctx, "alter table c_wp_20_options drop index autoload")
		require.Error(t, err)
		_, err = db.ExecContext(ctx, "drop index autoload on c_wp_20_options")
		require.Error(t, err)
		_, err = db.ExecContext(ctx, "create index idx_extra on c_wp_20_options (extra)")
		require.Error(t, err)

		// TRUNCATE TABLE resets base + unique + secondary index tables cleanly.
		exec("truncate table c_wp_20_options")
		require.Equal(t, 0, queryCount("select count(*) from c_wp_20_options"))
		exec("insert into c_wp_20_options (option_name, option_value, autoload) values ('siteurl', 'https://after-truncate.example', 'yes')")
		require.Equal(t, []string{"https://after-truncate.example"}, queryStrings("select option_value from c_wp_20_options where option_name = 'SITEURL' and autoload = 'YES'"))

		// The utf8mb3 spelling selects the same V1 physical-key contract. Keep a
		// small WordPress-shaped public-path control alongside the full utf8mb4
		// matrix above rather than duplicating every DML permutation.
		exec(`CREATE TABLE c_wp_20_options_utf8mb3 (
			option_id bigint(20) unsigned NOT NULL auto_increment,
			option_name varchar(191) NOT NULL default '',
			option_value longtext NOT NULL,
			autoload varchar(20) NOT NULL default 'yes',
			PRIMARY KEY (option_id),
			UNIQUE KEY option_name (option_name),
			KEY autoload (autoload)
		) DEFAULT CHARACTER SET utf8mb3 COLLATE utf8mb3_unicode_ci`)
		exec("insert into c_wp_20_options_utf8mb3 (option_name, option_value, autoload) values ('SiteURL', 'https://mb3.example', 'yes')")
		_, err = db.ExecContext(ctx, "insert into c_wp_20_options_utf8mb3 (option_name, option_value, autoload) values ('siteurl', 'dup', 'no')")
		require.Error(t, err)
		require.Equal(t, []string{"SiteURL"}, queryStrings("select option_name from c_wp_20_options_utf8mb3 where autoload = 'YES'"))
		exec("insert into c_wp_20_options_utf8mb3 (option_name, option_value, autoload) values ('siteurl', 'https://mb3-new.example', 'auto') on duplicate key update option_value = values(option_value), autoload = values(autoload)")
		require.Equal(t, []string{"https://mb3-new.example"}, queryStrings("select option_value from c_wp_20_options_utf8mb3 where option_name = 'SITEURL' and autoload = 'AUTO'"))
		exec("update c_wp_20_options_utf8mb3 set autoload = 'off' where option_name = 'siteurl'")
		require.Equal(t, []string{"SiteURL"}, queryStrings("select option_name from c_wp_20_options_utf8mb3 where autoload = 'OFF'"))
		exec("delete from c_wp_20_options_utf8mb3 where option_name = 'SITEURL'")
		require.Equal(t, 0, queryCount("select count(*) from c_wp_20_options_utf8mb3"))
		exec("insert into c_wp_20_options_utf8mb3 (option_name, option_value, autoload) values ('siteurl', 'https://mb3-reinsert.example', 'yes')")
		require.Equal(t, 1, queryCount("select count(*) from c_wp_20_options_utf8mb3 where autoload = 'YES'"))

		// Mixed secondary indexes on a V1 table: nullable Unicode secondary,
		// composite secondary, prefix secondary, and non-Unicode int secondary.
		exec(`create table v1_secondary_variants (
			id int primary key,
			u varchar(64) collate utf8mb4_unicode_ci unique,
			s varchar(32) collate utf8mb4_unicode_ci,
			doc longtext collate utf8mb4_unicode_ci,
			n int,
			key k_s (s),
			key k_sn (s, n),
			key k_doc (doc(8)),
			key k_n (n)
		)`)
		exec("insert into v1_secondary_variants values (1, 'Alpha', 'Yes', 'Hello World', 10), (2, 'Beta', null, 'Other Text', 20), (3, 'Gamma', 'YES', null, null)")
		_, err = db.ExecContext(ctx, "insert into v1_secondary_variants values (4, 'alpha', 'No', 'dup', 30)")
		require.Error(t, err)
		require.Equal(t, []string{"1", "3"}, queryStrings("select id from v1_secondary_variants where s = 'yes' order by id"))
		require.Equal(t, []string{"2"}, queryStrings("select id from v1_secondary_variants where s is null"))
		require.Equal(t, []string{"1"}, queryStrings("select id from v1_secondary_variants where n = 10"))
		require.Equal(t, []string{"1", "2"}, queryStrings("select id from v1_secondary_variants where n < 25 order by id"))
		require.Equal(t, []string{"3"}, queryStrings("select id from v1_secondary_variants where n is null"))
		exec("update v1_secondary_variants set s = 'No', n = 15, doc = 'Updated Doc' where id = 2")
		require.Equal(t, []string{"2"}, queryStrings("select id from v1_secondary_variants where s = 'NO' and n = 15"))
		exec("delete from v1_secondary_variants where id = 2")
		require.Equal(t, 2, queryCount("select count(*) from v1_secondary_variants"))
		require.Equal(t, 0, queryCount("select count(*) from v1_secondary_variants where n = 15"))

		// Non-B-tree index kinds remain guarded alongside native Unicode unique.
		_, err = db.ExecContext(ctx, "create table v1_fulltext_rejected (id int primary key, u varchar(32) collate utf8mb4_unicode_ci unique, doc text, fulltext key ft_doc (doc))")
		require.Error(t, err)
		_, err = db.ExecContext(ctx, "create table v1_master_rejected (id int primary key, u varchar(32) collate utf8mb4_unicode_ci unique, s varchar(32), key mk_s using master (s))")
		require.Error(t, err)
	})
}

// Verify hidden keys directly: base-table reads can succeed even when index
// maintenance leaves an orphan or writes a differently encoded prefix.
func TestUnicodeCollationPrefixedSecondaryIndexDML(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		const schema = "unicode_prefix_dml_34272"
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		db.SetMaxOpenConns(1)
		defer cleanupSQLIntegration(t, cn, "drop database if exists "+schema)
		execSQLRequire(t, ctx, db, "create database "+schema)
		execSQLRequire(t, ctx, db, "use "+schema)

		indexTable := func(t *testing.T, table, index string) string {
			t.Helper()
			var name string
			require.NoError(t, db.QueryRowContext(ctx, "select distinct i.index_table_name from mo_catalog.mo_indexes i join mo_catalog.mo_tables t on i.table_id=t.rel_id where t.reldatabase=? and t.relname=? and i.name=?", schema, table, index).Scan(&name))
			require.NotEmpty(t, name)
			return "`" + name + "`"
		}
		keys := func(t *testing.T, statement string) []string {
			t.Helper()
			rows, err := db.QueryContext(ctx, statement)
			require.NoError(t, err, statement)
			defer rows.Close()
			var result []string
			for rows.Next() {
				var key string
				require.NoError(t, rows.Scan(&key))
				result = append(result, key)
			}
			require.NoError(t, rows.Err())
			return result
		}
		checkKeys := func(t *testing.T, table, hidden, expression string, count int) {
			t.Helper()
			want := keys(t, "select hex("+expression+") from "+table+" order by id")
			require.Len(t, want, count)
			got := keys(t, "select hex(__mo_index_idx_col) from "+hidden+" order by __mo_index_pri_col")
			require.Equal(t, want, got)
		}
		t.Run("binary composite unique", func(t *testing.T) {
			exec := func(q string) { execSQLRequire(t, ctx, db, q) }
			exec("create table bin_unique_composite (id int primary key, u varchar(20) collate utf8mb4_unicode_ci unique, b binary(4), n int, unique key uq_bn(b(2),n))")
			hidden := indexTable(t, "bin_unique_composite", "uq_bn")
			exec("insert into bin_unique_composite values (1, 'Alpha', X'41424344', 1)")
			// V1 UNIQUE keys persisted before regular secondary indexes were
			// admitted contain the prefix padded to the declared BINARY width.
			require.Equal(t, []string{"4601414200FF00FF003A1501"}, keys(t, "select hex(__mo_index_idx_col) from "+hidden))
			_, err := db.ExecContext(ctx, "insert into bin_unique_composite values (2, 'Beta', X'41424546', 1)")
			var sqlErr *mysql.MySQLError
			require.ErrorAs(t, err, &sqlErr)
			require.Equal(t, uint16(1062), sqlErr.Number)
			require.Equal(t, []string{"1:41424344"}, keys(t, "select concat(id, ':', hex(b)) from bin_unique_composite"))
		})
		t.Run("binary composite unique replace delete", func(t *testing.T) {
			exec := func(q string) { execSQLRequire(t, ctx, db, q) }
			exec("create table bin_unique_replace (id int primary key, u varchar(20) collate utf8mb4_unicode_ci unique, b binary(4), n int, unique key uq_bn(b(2),n))")
			hidden := indexTable(t, "bin_unique_replace", "uq_bn")
			exec("replace into bin_unique_replace values (1, 'Alpha', X'41424344', 1)")
			// Existing REPLACE keys retain the shortened BINARY prefix.
			require.Equal(t, []string{"1:41424344"}, keys(t, "select concat(id, ':', hex(b)) from bin_unique_replace"))
			require.Equal(t, []string{"46014142003A1501"}, keys(t, "select hex(__mo_index_idx_col) from "+hidden))
			exec("delete from bin_unique_replace where id=1")
			require.Empty(t, keys(t, "select cast(id as varchar) from bin_unique_replace"))
			require.Empty(t, keys(t, "select hex(__mo_index_idx_col) from "+hidden))
		})
		t.Run("binary single unique odku", func(t *testing.T) {
			exec := func(q string) { execSQLRequire(t, ctx, db, q) }
			exec("create table bin_unique_single (id int primary key, u varchar(20) collate utf8mb4_unicode_ci unique, b binary(4), payload int default 0, unique key uq_b(b(2)))")
			hidden := indexTable(t, "bin_unique_single", "uq_b")
			exec("insert into bin_unique_single (id,u,b) values (1, 'Alpha', X'41424344')")
			require.Equal(t, []string{"41420000"}, keys(t, "select hex(__mo_index_idx_col) from "+hidden))
			exec("insert into bin_unique_single (id,u,b) values (2, 'Beta', X'41424546') on duplicate key update payload=1")
			require.Equal(t, []string{"1:41424344:1"}, keys(t, "select concat(id, ':', hex(b), ':', payload) from bin_unique_single"))
			require.Equal(t, []string{"Alpha"}, keys(t, "select u from bin_unique_single"))
			require.Equal(t, []string{"41420000"}, keys(t, "select hex(__mo_index_idx_col) from "+hidden))
		})
		t.Run("binary insert delete", func(t *testing.T) {
			exec := func(q string) { execSQLRequire(t, ctx, db, q) }
			exec("create table bin_delete (id int primary key, u varchar(20) collate utf8mb4_unicode_ci unique, b binary(4), key k_b(b(2)))")
			hidden := indexTable(t, "bin_delete", "k_b")
			exec("insert into bin_delete values (1, 'Alpha', 'ABCD')")
			require.Equal(t, []string{"46014142003A1501"}, keys(t, "select hex(__mo_index_idx_col) from "+hidden))
			exec("delete from bin_delete where id=1")
			checkKeys(t, "bin_delete", hidden, "physical_serial_full(substring(b,1,2),id)", 0)
		})
		t.Run("binary mutations", func(t *testing.T) {
			exec := func(q string) { execSQLRequire(t, ctx, db, q) }
			exec("create table bin_mutations (id int primary key, u varchar(20) collate utf8mb4_unicode_ci unique, b binary(4), key k_b(b(2)))")
			hidden := indexTable(t, "bin_mutations", "k_b")
			check := func(want []string) {
				t.Helper()
				require.Equal(t, want, keys(t, "select concat(id, ':', hex(b)) from bin_mutations order by id"))
				checkKeys(t, "bin_mutations", hidden, "physical_serial_full(substring(b,1,2),id)", len(want))
			}
			exec("insert into bin_mutations values (1, 'Alpha', 'ABCD'), (2, 'Beta', 'X')")
			check([]string{"1:41424344", "2:58000000"})
			exec("update bin_mutations set b='CDEF' where id=1")
			check([]string{"1:43444546", "2:58000000"})
			exec("insert into bin_mutations values (3, 'alpha', 'EFGH') on duplicate key update b=values(b)")
			check([]string{"1:45464748", "2:58000000"})
			exec("replace into bin_mutations values (4, 'ALPHA', 'GHIJ')")
			check([]string{"2:58000000", "4:4748494A"})
			exec("delete from bin_mutations where id=4")
			check([]string{"2:58000000"})
			exec("delete from bin_mutations where id=2")
			check(nil)
		})
		t.Run("unicode character prefixes", func(t *testing.T) {
			exec := func(q string) { execSQLRequire(t, ctx, db, q) }
			exec("create table unicode_prefix (id int primary key, u varchar(20) unique, c char(8), v varchar(8), doc text, key k(c(2),v(2),doc(2))) default character set utf8mb4 collate utf8mb4_unicode_ci")
			hidden := indexTable(t, "unicode_prefix", "k")
			check := func(count int) {
				t.Helper()
				checkKeys(t, "unicode_prefix", hidden, "physical_serial_full(substring(c,1,2),substring(v,1,2),substring(doc,1,2),id)", count)
			}
			exec("insert into unicode_prefix values (1,'Alpha','É猫x','é猫y','É猫z')")
			check(1)
			exec("update unicode_prefix set c='山É',v='É山',doc='山é' where id=1")
			check(1)
			exec("delete from unicode_prefix where id=1")
			check(0)
		})
		t.Run("foreign key set null", func(t *testing.T) {
			exec := func(q string) { execSQLRequire(t, ctx, db, q) }
			exec("create table p (id int primary key)")
			exec("create table c (id int primary key, u varchar(20) collate utf8mb4_unicode_ci unique, pid int, doc varchar(20), key k(pid,doc(3)), foreign key(pid) references p(id) on delete set null)")
			hidden := indexTable(t, "c", "k")
			check := func() {
				t.Helper()
				require.Equal(t, []string{"1"}, keys(t, "select cast(id as varchar) from c where pid is null and doc='abcdef' and u='Alpha'"))
				checkKeys(t, "c", hidden, "physical_serial_full(pid,substring(doc,1,3),id)", 1)
			}
			exec("insert into p values (1)")
			exec("insert into c values (1, 'Alpha', 1, 'abcdef')")
			checkKeys(t, "c", hidden, "physical_serial_full(pid,substring(doc,1,3),id)", 1)
			exec("delete from p where id=1")
			require.Empty(t, keys(t, "select cast(id as varchar) from p"))
			check()
			exec("insert into p values (1)")
			exec("update c set pid=1 where id=1")
			exec("replace into p values (1)")
			require.Equal(t, []string{"1"}, keys(t, "select cast(id as varchar) from p"))
			check()
		})
		t.Run("prefix of primary key", func(t *testing.T) {
			exec := func(q string) { execSQLRequire(t, ctx, db, q) }
			exec("create table pk_prefix_bin (id binary(4) primary key, u varchar(20) collate utf8mb4_unicode_ci unique, n int, key k (id(2), n))")
			hiddenK := indexTable(t, "pk_prefix_bin", "k")
			hiddenU := indexTable(t, "pk_prefix_bin", "u")

			// SHOW CREATE TABLE and SHOW INDEX must hide the internal alias PK suffix
			// while preserving the declared prefix length metadata.
			var showTbl, showDDL string
			require.NoError(t, db.QueryRowContext(ctx, "show create table pk_prefix_bin").Scan(&showTbl, &showDDL))
			require.Contains(t, showDDL, "KEY `k` (`id`(2),`n`)")
			require.NotContains(t, showDDL, "__mo_alias_")
			shownCols := func() []string {
				showIdxRows, err := db.QueryContext(ctx, "show index from pk_prefix_bin where Key_name = 'k'")
				require.NoError(t, err)
				defer showIdxRows.Close()
				cols, err := showIdxRows.Columns()
				require.NoError(t, err)
				colNameIdx, subPartIdx := -1, -1
				for i, name := range cols {
					switch name {
					case "Column_name":
						colNameIdx = i
					case "Sub_part":
						subPartIdx = i
					}
				}
				require.NotEqual(t, -1, colNameIdx)
				require.NotEqual(t, -1, subPartIdx)
				var out []string
				for showIdxRows.Next() {
					raw := make([]any, len(cols))
					dest := make([]any, len(cols))
					for i := range raw {
						dest[i] = &raw[i]
					}
					require.NoError(t, showIdxRows.Scan(dest...))
					colStr := fmt.Sprintf("%s", raw[colNameIdx])
					if b, ok := raw[colNameIdx].([]byte); ok {
						colStr = string(b)
					}
					subStr := "NULL"
					if raw[subPartIdx] != nil {
						if b, ok := raw[subPartIdx].([]byte); ok {
							subStr = string(b)
						} else {
							subStr = fmt.Sprintf("%v", raw[subPartIdx])
						}
					}
					out = append(out, colStr+":"+subStr)
				}
				require.NoError(t, showIdxRows.Err())
				return out
			}()
			require.Equal(t, []string{"id:2", "n:NULL"}, shownCols)

			checkBin := func(wantRows, wantU []string) {
				t.Helper()
				require.Equal(t, wantRows, keys(t, "select concat(hex(id), ':', n) from pk_prefix_bin order by id"))
				require.Equal(t, wantU, keys(t, "select u from pk_prefix_bin order by id"))
				checkKeys(t, "pk_prefix_bin", hiddenK, "physical_serial_full(substring(id,1,2),n,id)", len(wantRows))
				checkKeys(t, "pk_prefix_bin", hiddenU, "physical_collation_key(u)", len(wantRows))
			}

			// Exact colliding-prefix PK rows: INSERT, index lookup, UPDATE (non-PK & PK),
			// ODKU, REPLACE, and DELETE must keep sibling hidden entries intact.
			exec("insert into pk_prefix_bin values ('ABCD', 'Alpha', 1), ('ABEF', 'Beta', 1)")
			checkBin([]string{"41424344:1", "41424546:1"}, []string{"Alpha", "Beta"})
			require.Equal(t, []string{"41424344:1"}, keys(t, "select concat(hex(id), ':', n) from pk_prefix_bin force index(k) where id = 'ABCD' and n = 1"))
			require.Equal(t, []string{"41424546:1"}, keys(t, "select concat(hex(id), ':', n) from pk_prefix_bin force index(k) where id = 'ABEF' and n = 1"))

			exec("update pk_prefix_bin set n = 2 where id = 'ABCD'")
			checkBin([]string{"41424344:2", "41424546:1"}, []string{"Alpha", "Beta"})
			exec("update pk_prefix_bin set id = 'ABGH' where id = 'ABCD'")
			checkBin([]string{"41424546:1", "41424748:2"}, []string{"Beta", "Alpha"})
			exec("insert into pk_prefix_bin values ('ABEF', 'Gamma', 9) on duplicate key update n = values(n)")
			checkBin([]string{"41424546:9", "41424748:2"}, []string{"Beta", "Alpha"})
			exec("replace into pk_prefix_bin values ('ABEF', 'Delta', 3)")
			checkBin([]string{"41424546:3", "41424748:2"}, []string{"Delta", "Alpha"})
			exec("delete from pk_prefix_bin where id = 'ABGH'")
			checkBin([]string{"41424546:3"}, []string{"Delta"})

			// Short zero-padded BINARY(4) PKs sharing the first 2 bytes ('A\0')
			// must also remain distinct and cleanly removable.
			exec("insert into pk_prefix_bin values ('A', 'One', 5), (X'41005859', 'Two', 5)")
			checkBin([]string{"41000000:5", "41005859:5", "41424546:3"}, []string{"One", "Two", "Delta"})
			exec("delete from pk_prefix_bin where id = X'41000000'")
			checkBin([]string{"41005859:5", "41424546:3"}, []string{"Two", "Delta"})

			// Single-column KEY (id(2)) and trailing KEY (n, id(2)) must preserve
			// distinct full-PK suffixes; duplicate logical column names in one index
			// remain rejected by mo_indexes(id, column_name).
			_, err = db.ExecContext(ctx, "create table pk_prefix_dup_rejected (id binary(4) primary key, u varchar(20) collate utf8mb4_unicode_ci unique, key k_dup (id(2), id))")
			require.Error(t, err)
			exec("create table pk_prefix_shapes (id binary(4) primary key, u varchar(20) collate utf8mb4_unicode_ci unique, n int, key k_single (id(2)), key k_trail (n, id(2)))")
			hSingle := indexTable(t, "pk_prefix_shapes", "k_single")
			hTrail := indexTable(t, "pk_prefix_shapes", "k_trail")
			checkShapes := func(want []string) {
				t.Helper()
				require.Equal(t, want, keys(t, "select concat(hex(id), ':', n) from pk_prefix_shapes order by id"))
				checkKeys(t, "pk_prefix_shapes", hSingle, "physical_serial_full(substring(id,1,2),id)", len(want))
				checkKeys(t, "pk_prefix_shapes", hTrail, "physical_serial_full(n,substring(id,1,2),id)", len(want))
			}
			exec("insert into pk_prefix_shapes values ('ABCD', 'Alpha', 1), ('ABEF', 'Beta', 1)")
			checkShapes([]string{"41424344:1", "41424546:1"})
			require.Equal(t, []string{"41424344:1"}, keys(t, "select concat(hex(id), ':', n) from pk_prefix_shapes force index(k_single) where id = 'ABCD'"))
			require.Equal(t, []string{"41424546:1"}, keys(t, "select concat(hex(id), ':', n) from pk_prefix_shapes force index(k_trail) where n = 1 and id = 'ABEF'"))
			exec("update pk_prefix_shapes set n = 7 where id = 'ABCD'")
			checkShapes([]string{"41424344:7", "41424546:1"})
			exec("replace into pk_prefix_shapes values ('ABCD', 'Alpha2', 8)")
			checkShapes([]string{"41424344:8", "41424546:1"})
			exec("delete from pk_prefix_shapes where id = 'ABCD'")
			checkShapes([]string{"41424546:1"})

			// VARCHAR(20) primary key with prefixed secondary index + forced lookup.
			exec("create table pk_prefix_vc (id varchar(20) primary key, u varchar(20) collate utf8mb4_unicode_ci unique, n int, key k (id(2), n))")
			hVC := indexTable(t, "pk_prefix_vc", "k")
			checkVC := func(want []string) {
				t.Helper()
				require.Equal(t, want, keys(t, "select concat(id, ':', n) from pk_prefix_vc order by id"))
				checkKeys(t, "pk_prefix_vc", hVC, "physical_serial_full(substring(id,1,2),n,id)", len(want))
			}
			exec("insert into pk_prefix_vc values ('ABCD', 'Alpha', 1), ('ABEF', 'Beta', 1)")
			checkVC([]string{"ABCD:1", "ABEF:1"})
			require.Equal(t, []string{"ABCD:1"}, keys(t, "select concat(id, ':', n) from pk_prefix_vc force index(k) where id = 'ABCD' and n = 1"))
			exec("update pk_prefix_vc set n = 4 where id = 'ABCD'")
			checkVC([]string{"ABCD:4", "ABEF:1"})
			exec("insert into pk_prefix_vc values ('ABEF', 'Gamma', 6) on duplicate key update n = values(n)")
			checkVC([]string{"ABCD:4", "ABEF:6"})
			exec("replace into pk_prefix_vc values ('ABCD', 'Delta', 2)")
			checkVC([]string{"ABCD:2", "ABEF:6"})
			exec("delete from pk_prefix_vc where id = 'ABCD'")
			checkVC([]string{"ABEF:6"})

			// Foreign-key ON DELETE SET NULL on a child table whose PK is prefixed in a secondary index.
			exec("create table pk_prefix_fk_p (id int primary key)")
			exec("create table pk_prefix_fk_c (id binary(4) primary key, u varchar(20) collate utf8mb4_unicode_ci unique, pid int, key k (id(2), pid), foreign key (pid) references pk_prefix_fk_p(id) on delete set null)")
			hFKC := indexTable(t, "pk_prefix_fk_c", "k")
			exec("insert into pk_prefix_fk_p values (1)")
			exec("insert into pk_prefix_fk_c values ('ABCD', 'Alpha', 1), ('ABEF', 'Beta', 1)")
			checkKeys(t, "pk_prefix_fk_c", hFKC, "physical_serial_full(substring(id,1,2),pid,id)", 2)
			exec("delete from pk_prefix_fk_p where id = 1")
			require.Equal(t, []string{"41424344", "41424546"}, keys(t, "select hex(id) from pk_prefix_fk_c where pid is null order by id"))
			checkKeys(t, "pk_prefix_fk_c", hFKC, "physical_serial_full(substring(id,1,2),pid,id)", 2)
		})
	})
}
