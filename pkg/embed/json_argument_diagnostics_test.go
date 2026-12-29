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
	"fmt"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

func TestJSONArgumentDiagnosticsSQL(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		dsn := fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port)
		db, err := sql.Open("mysql", dsn)
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		exec := func(statement string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, statement)
			require.NoError(t, err, statement)
		}
		exec("create database json_argument_diagnostics")
		defer func() {
			cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			defer cancel()
			_, err := conn.ExecContext(cleanupCtx, "drop database json_argument_diagnostics")
			require.NoError(t, err)
		}()
		exec("use json_argument_diagnostics")
		exec("create table documents (id int primary key, doc json, raw varchar(32))")
		exec(`insert into documents values (1, '{"a":1}', '{bad}')`)

		for _, tc := range []struct {
			name, statement string
			number          uint16
			state, message  string
		}{
			{"cast_literal", `select cast('{bad}' as json)`, 3141, "22032", "argument 1 to function cast_as_json"},
			{"cast_column", `select cast(raw as json) from documents`, 3141, "22032", "argument 1 to function cast_as_json"},
			{"cast_plugin_argument", `select * from moplugin_table(cast('stage://llmstage/cat.wasm' as json), 'cat', null, '[1,2,3]') as f`, 3141, "22032", "argument 1 to function cast_as_json"},
			{"document_offset", "select json_type('not json')", 3141, "22032", `"Invalid value." at position 1.`},
			{"object_offset", "select json_extract(raw, '$') from documents", 3141, "22032", `"Missing a name for object member." at position 1.`},
			{"path_offset", "select json_extract('[0]', '$[-1]')", 3143, "42000", "around character position 2."},
			{"path_root", "select json_extract(doc, 'no-dollar') from documents", 3143, "42000", "around character position 1."},
			{"regexp_option", "select regexp_instr('abc','b',1,1,2)", 1210, "HY000", "Incorrect arguments to regexp_instr: return_option must be 1 or 0."},
			{"regexp_position", "select regexp_instr('abc','b',0)", 3686, "HY000", "Index out of bounds in regular expression search."},
			{"regexp_replace_position", "select regexp_replace('abc','b','x',0)", 1583, "42000", "Incorrect parameters in the call to native function 'regexp_replace'"},
			{"extract_document", `select json_extract('{bad}', '$.a')`, 3141, "22032", "argument 1 to function json_extract"},
			{"depth_document", `select json_depth('{bad}')`, 3141, "22032", "argument 1 to function json_depth"},
			{"type_document", `select json_type('{bad}')`, 3141, "22032", "argument 1 to function json_type"},
			{"keys_document", `select json_keys('{bad}', '$.a')`, 3141, "22032", "argument 1 to function json_keys"},
			{"contains_document", `select json_contains('{bad}', '1')`, 3141, "22032", "argument 1 to function json_contains"},
			{"contains_candidate", `select json_contains('{"a":1}', '{bad}')`, 3141, "22032", "argument 2 to function json_contains"},
			{"contains_path_document", `select json_contains_path('{bad}', 'one', '$.a')`, 3141, "22032", "argument 1 to function json_contains_path"},
			{"keys_root_document", `select json_keys('{bad}')`, 3141, "22032", "argument 1 to function json_keys"},
			{"length_document", `select json_length('{bad}')`, 3141, "22032", "argument 1 to function json_length"},
			{"length_with_path_document", `select json_length('{bad}', '$.a')`, 3141, "22032", "argument 1 to function json_length"},
			{"remove_document", `select json_remove('{bad}', '$.a')`, 3141, "22032", "argument 1 to function json_remove"},
			{"overlaps_candidate", `select json_overlaps('[]', '{bad}')`, 3141, "22032", "argument 2 to function json_overlaps"},
			{"merge_patch_document", `select json_merge_patch('{}', '{bad}')`, 3141, "22032", "argument 2 to function json_merge_patch"},
			{"member_of_document", `select 1 member of ('{bad}')`, 3141, "22032", "argument 2 to function member of"},
			{"schema_document", `select json_schema_valid('{}', '{bad}')`, 3141, "22032", "argument 2 to function json_schema_valid"},
			{"pretty_document", `select json_pretty('{bad}')`, 3141, "22032", "argument 1 to function json_pretty"},
			{"set_document", `select json_set('{bad}', '$.a', 1)`, 3141, "22032", "argument 1 to function json_set"},
			{"array_append_document", `select json_array_append('{bad}', '$.a', 1)`, 3141, "22032", "argument 1 to function json_array_append"},
			{"set_path", `select json_set('{}', 'no-dollar', 1)`, 3143, "42000", "Invalid JSON path expression."},
			{"extract_negative_index", `select json_extract('[0]', '$[-1]')`, 3143, "42000", "Invalid JSON path expression."},
			{"extract_no_root", `select json_extract(doc, 'no-dollar') from documents`, 3143, "42000", "Invalid JSON path expression."},
			{"contains_path", `select json_contains('[0]', '0', '$[-1]')`, 3143, "42000", "Invalid JSON path expression."},
			{"contains_path_bad_mode", `select json_contains_path('[0]', 'bad-mode', '$[0]')`, 3154, "42000", "The oneOrAll argument to json_contains_path"},
			{"contains_path_no_root", `select json_contains_path('[0]', 'one', 'no-dollar')`, 3143, "42000", "Invalid JSON path expression."},
			{"keys_path", `select json_keys('{}', 'no-dollar')`, 3143, "42000", "Invalid JSON path expression."},
			{"length_path", `select json_length('[0]', '$[-1]')`, 3143, "42000", "Invalid JSON path expression."},
			{"remove_path", `select json_remove('[0]', '$[-1]')`, 3143, "42000", "Invalid JSON path expression."},
			{"remove_root", `select json_remove('{}', '$')`, 3153, "42000", "The path expression '$' is not allowed in this context."},
			{"remove_wildcard", `select json_remove('{}', '$.*')`, 3149, "42000", "path expressions may not contain"},
			{"objectagg_null_key", `select json_objectagg(null, 1)`, 3158, "22032", "JSON documents may not contain NULL member names."},
			{"object_null_key", `select json_object(null, 1)`, 3158, "22032", "JSON documents may not contain NULL member names."},
			{"insert_implicit", `insert into documents values (2, '{bad}', '')`, 3140, "22032", "invalid input: json text {bad}"},
			{"insert_select_implicit", `insert into documents select 3, raw, raw from documents where id = 1`, 20301, "HY000", "invalid input: json text {bad}"},
			{"insert_explicit", `insert into documents values (2, cast('{bad}' as json), '')`, 3141, "22032", "argument 1 to function cast_as_json"},
			{"update_implicit", `update documents set doc = raw where id = 1`, 20301, "HY000", "invalid input: json text {bad}"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				_, err := conn.ExecContext(ctx, tc.statement)
				var mysqlErr *mysql.MySQLError
				require.ErrorAs(t, err, &mysqlErr, tc.statement)
				require.Equal(t, tc.number, mysqlErr.Number, "%s: %v", tc.statement, err)
				require.Equal(t, tc.state, string(mysqlErr.SQLState[:]), tc.statement)
				require.Contains(t, mysqlErr.Message, tc.message, tc.statement)
			})
		}

		t.Run("regexp_row_option", func(t *testing.T) {
			var start, end int
			require.NoError(t, conn.QueryRowContext(ctx, "select regexp_instr('abc','b',1,1,id-1),regexp_instr('abc','b',1,1,id+1) from documents").Scan(&start, &end))
			require.Equal(t, 2, start)
			require.Equal(t, 3, end)
		})
		t.Run("prepared_cast", func(t *testing.T) {
			stmt, err := conn.PrepareContext(ctx, "select cast(? as json)")
			require.NoError(t, err)
			defer stmt.Close()

			var doc string
			err = stmt.QueryRowContext(ctx, "{bad}").Scan(&doc)
			var mysqlErr *mysql.MySQLError
			require.ErrorAs(t, err, &mysqlErr)
			require.Equal(t, uint16(3141), mysqlErr.Number, err)
			require.Equal(t, "22032", string(mysqlErr.SQLState[:]))

			require.NoError(t, stmt.QueryRowContext(ctx, "{}").Scan(&doc))
			require.Equal(t, "{}", doc)
		})

		t.Run("valid_json", func(t *testing.T) {
			var doc, extracted, typ, keys, removed, aggregate string
			var depth, contains, found, length int
			require.NoError(t, conn.QueryRowContext(ctx, `select
				cast('{"a":1}' as json), json_extract(doc, '$.a'), json_depth(doc),
				json_type(doc), json_keys(doc), json_contains(doc, '1', '$.a'),
				json_contains_path(doc, 'one', '$.a'), json_length(doc), json_remove(doc, '$.a'),
				(select json_objectagg('a', NULL))
				from documents where id = 1`).Scan(
				&doc, &extracted, &depth, &typ, &keys, &contains, &found, &length, &removed, &aggregate))
			require.JSONEq(t, `{"a":1}`, doc)
			require.Equal(t, "1", extracted)
			require.Equal(t, 2, depth)
			require.Equal(t, "OBJECT", typ)
			require.JSONEq(t, `["a"]`, keys)
			require.Equal(t, 1, contains)
			require.Equal(t, 1, found)
			require.Equal(t, 1, length)
			require.Equal(t, "{}", removed)
			require.JSONEq(t, `{"a":null}`, aggregate)
		})
		t.Run("sql_null", func(t *testing.T) {
			var castNull, extractNull, depthNull, typeNull, keysNull, containsNull, pathNull, lengthNull, removeNull sql.NullString
			require.NoError(t, conn.QueryRowContext(ctx, `select
				cast(NULL as json), json_extract(NULL, '$.a'), json_depth(NULL),
				json_type(NULL), json_keys(NULL), json_contains(NULL, '1'),
				json_contains_path(NULL, 'one', '$.a'), json_length(NULL), json_remove(NULL, '$.a')`).Scan(
				&castNull, &extractNull, &depthNull, &typeNull, &keysNull, &containsNull, &pathNull, &lengthNull, &removeNull))
			require.Equal(t, [9]sql.NullString{}, [9]sql.NullString{
				castNull, extractNull, depthNull, typeNull, keysNull, containsNull, pathNull, lengthNull, removeNull,
			})
		})
	})
}
