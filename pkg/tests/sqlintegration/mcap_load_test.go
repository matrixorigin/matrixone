// Copyright 2021 Matrix Origin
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
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/stretchr/testify/require"
)

func TestMCAPSQL(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		defer cleanupSQLIntegration(t, cn, "drop database if exists mcap_sql")
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		exec := func(query string) sql.Result {
			t.Helper()
			result, err := conn.ExecContext(ctx, query)
			require.NoError(t, err, query)
			return result
		}
		count := func(query string, expected int) {
			t.Helper()
			var n int
			require.NoError(t, conn.QueryRowContext(ctx, query).Scan(&n), query)
			require.Equal(t, expected, n, query)
		}
		fail := func(query, expected string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, query)
			require.ErrorContains(t, err, expected, query)
		}
		dir := t.TempDir()
		for _, name := range []string{"direct", "none", "zstd", "lz4", "routing/a", "routing/b", "routing/z", "routing/matched/a"} {
			data, err := os.ReadFile(filepath.Join("..", "..", "sql", "colexec", "external", "testdata", "mcap", name+".mcap"))
			require.NoError(t, err)
			output := filepath.Join(dir, name+".mcap")
			require.NoError(t, os.MkdirAll(filepath.Dir(output), 0700))
			require.NoError(t, os.WriteFile(output, data, 0600))
		}
		source := func(pattern string) string {
			return fmt.Sprintf("infile {'filepath'='%s','format'='mcap'", filepath.Join(dir, pattern))
		}
		exec("create database mcap_sql")
		exec("use mcap_sql")
		exec("create external table speeds(speed int,mcap_log_time bigint unsigned,mcap_publish_time bigint unsigned,mcap_sequence int unsigned,pose json,s varchar(10),nullable int,missing int) " + source("*.mcap") + ",'topic'='/speed'}")
		count("select count(*) from speeds", 8)
		count("select count(*) from speeds where speed=17 and mcap_sequence=4294967295 and mcap_publish_time-mcap_log_time=100 and mcap_log_time>=9007199254740993 and json_extract(pose,'$.x[0]')=1 and nullable is null and missing is null", 4)
		count("select count(*) from speeds where speed=18 and mcap_sequence=0 and mcap_publish_time-mcap_log_time=199 and pose is null and s='' and nullable is null and missing is null", 4)
		exec("create external table direct_speed(speed int) " + source("direct.mcap") + ",'topic'='/speed'}")
		count("select count(*) from direct_speed", 2)
		exec("create external table invalid_scalar(s int,mcap_data blob) " + source("direct.mcap") + ",'topic'='/speed'}")
		count("select count(*) from invalid_scalar", 2)
		count("select count(*) from (select mcap_data from invalid_scalar) u", 2)
		count("select count(1) from invalid_scalar", 2)
		count("select count(*) from invalid_scalar where rand() < 2", 2)
		count("select count(mcap_data) from invalid_scalar", 2)
		count("select count(*) from invalid_scalar a cross join invalid_scalar b", 4)
		func() {
			rows, err := conn.QueryContext(ctx, "select 7 from invalid_scalar")
			require.NoError(t, err)
			defer rows.Close()
			n := 0
			for rows.Next() {
				var value int
				require.NoError(t, rows.Scan(&value))
				require.Equal(t, 7, value)
				n++
			}
			require.NoError(t, rows.Err())
			require.Equal(t, 2, n)
		}()
		var invalid int
		require.ErrorContains(t, conn.QueryRowContext(ctx, "select s from invalid_scalar").Scan(&invalid), "MCAP")
		require.ErrorContains(t, conn.QueryRowContext(ctx, "select count(s) from invalid_scalar").Scan(&invalid), "MCAP")
		require.ErrorContains(t, conn.QueryRowContext(ctx, "select count(*) from invalid_scalar where s > 0").Scan(&invalid), "MCAP")
		exec("create external table unselected(s int,mcap_data blob) " + source("direct.mcap") + ",'topic'='/unselected'}")
		count("select count(*) from unselected", 1)
		count("select count(*) from unselected where hex(mcap_data)=hex('{\"malformed\":')", 1)
		require.ErrorContains(t, conn.QueryRowContext(ctx, "select s from unselected").Scan(&invalid), "MCAP")
		exec("create external table camera(mcap_data varbinary(3)) " + source("*.mcap") + ",'topic'='/camera'}")
		count("select count(*) from camera where hex(mcap_data)='00FF30' and length(mcap_data)=3", 4)
		count("select count(*) from camera where length(mcap_data)=0 and mcap_data is not null", 4)
		exec("create external table narrow(mcap_data varbinary(2)) " + source("direct.mcap") + ",'topic'='/camera'}")
		var raw string
		require.ErrorContains(t, conn.QueryRowContext(ctx, "select hex(mcap_data) from narrow").Scan(&raw), "MCAP")
		exec("create external table empty_stream(speed int) " + source("*.mcap") + ",'topic'='/absent'}")
		count("select count(*) from empty_stream", 0)
		var name, show string
		require.NoError(t, conn.QueryRowContext(ctx, "show create table direct_speed").Scan(&name, &show))
		exec(strings.Replace(show, "direct_speed", "replayed_speed", 1))
		count("select count(*) from replayed_speed", 2)

		exec("create table dst_speed(id bigint auto_increment primary key,speed int not null,k int default 7,g int generated always as (speed+1) stored,index idx_g(g))")
		exec("create table dst_camera(id bigint auto_increment primary key,mcap_data blob)")
		exec("create table dst_empty(speed int)")
		exec("create table one_speed(speed int)")
		exec("create table one_camera(mcap_data blob)")
		load := "load data " + source("*.mcap") + "}"
		result := exec(load + " into table dst_speed from '/speed' (speed), into table dst_camera from '/camera' (mcap_data), into table dst_empty from '/empty'")
		affected, err := result.RowsAffected()
		require.NoError(t, err)
		require.EqualValues(t, 16, affected)
		id, err := result.LastInsertId()
		require.NoError(t, err)
		require.Zero(t, id)
		count("select count(*) from dst_speed where k=7 and g=speed+1 and g in (18,19)", 8)
		count("select count(*) from dst_empty", 0)
		exec(load + " into table one_speed from '/speed'")
		exec(load + " into table one_camera from '/camera'")
		count("select count(*) from one_speed where speed in (17,18)", 8)
		count("select count(*) from one_camera where hex(mcap_data)='00FF30'", 4)
		count("select count(*) from dst_camera where hex(mcap_data)='00FF30'", 4)
		count("select count(*) from dst_camera where length(mcap_data)=0", 4)
		fail(load+" into table dst_speed from '/speed' (speed), into table dst_empty from '/absent'", "missing topic")
		count("select count(*) from dst_speed", 8)
		count("select count(*) from dst_empty", 0)
		exec("load data " + source("*.mcap") + ",'allow_missing'='true'} into table dst_speed from '/speed' (speed), into table dst_empty from '/absent'")
		count("select count(*) from dst_speed", 16)
		exec("create table reject_rows(speed int, constraint chk_speed check(speed<17))")
		fail(load+" into table dst_camera from '/camera' (mcap_data), into table reject_rows from '/speed'", "chk_speed")
		count("select count(*) from dst_camera", 8)
		count("select count(*) from reject_rows", 0)
		fail("load data "+source("absent*.mcap")+",'allow_missing'='true'} into table dst_empty from '/empty'", "the file does not exist")
		exec("begin")
		exec("load data " + source("direct.mcap") + "} into table dst_empty from '/speed'")
		count("select count(*) from dst_empty", 2)
		exec("rollback")
		count("select count(*) from dst_empty", 0)

		// Distinct topics are distributed across recordings. Their same-named
		// fields have different destination types. The final file has no rows.
		exec("create table route_a(x decimal(10,2) unsigned)")
		exec("create table route_b(x varchar(10))")
		exec("create table route_empty(x int)")
		exec("create table matched_only(x int)")
		routed := "load data " + source("routing/*.mcap") + "} into table route_a from '/a', into table route_b from '/b', into table route_empty from '/empty'"
		result = exec(routed)
		affected, err = result.RowsAffected()
		require.NoError(t, err)
		require.EqualValues(t, 2, affected)
		count("select count(*) from route_a where x=5", 1)
		count("select count(*) from route_b where x='five'", 1)
		count("select count(*) from route_empty", 0)
		exec("load data " + source("routing/matched/*.mcap") + "} into table matched_only from '/a'")
		count("select count(*) from matched_only where x=5", 1)
		fail(routed+", into table matched_only from '/absent'", "missing topic")
		count("select count(*) from route_a", 1)
		count("select count(*) from route_b", 1)

		// Re-resolve the glob at execute time and reject a missing topic.
		exec("prepare routed_load from '" + strings.ReplaceAll(routed, "'", "''") + "'")
		require.NoError(t, os.Remove(filepath.Join(dir, "routing", "b.mcap")))
		fail("execute routed_load", "missing topic")
		count("select count(*) from route_a", 1)
		count("select count(*) from route_b", 1)
		exec("deallocate prepare routed_load")

		// A glob with one file during PREPARE must still match a later
		// addition, and an empty set must fail even with allow_missing.
		prepared := "load data " + source("routing/matched/*.mcap") + ",'allow_missing'='true'} into table matched_only from '/a'"
		exec("prepare one_match from '" + strings.ReplaceAll(prepared, "'", "''") + "'")
		original := filepath.Join(dir, "routing", "matched", "a.mcap")
		added := filepath.Join(dir, "routing", "matched", "added.mcap")
		data, err := os.ReadFile(original)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(added, data, 0600))
		exec("execute one_match")
		count("select count(*) from matched_only", 3)
		require.NoError(t, os.Remove(original))
		require.NoError(t, os.Remove(added))
		fail("execute one_match", "the file does not exist")
		count("select count(*) from matched_only", 3)
		exec("deallocate prepare one_match")

		// Remove the first (nonempty string) message from the data-only
		// direct recording. The remaining /speed message has s="" and
		// nullable absent, so even zero-width columns can ingest it.
		direct, err := os.ReadFile(filepath.Join(dir, "direct.mcap"))
		require.NoError(t, err)
		empty := repeatMCAPMessages(t, direct, 1)
		for offset := 8; ; {
			require.LessOrEqual(t, offset+9, len(empty))
			end := offset + 9 + int(binary.LittleEndian.Uint64(empty[offset+1:offset+9]))
			require.LessOrEqual(t, end, len(empty))
			if empty[offset] == 0x05 {
				require.Contains(t, string(empty[offset+9:end]), `"Speed":17`)
				empty = append(empty[:offset], empty[end:]...)
				break
			}
			require.NotEqual(t, byte(0x0f), empty[offset])
			offset = end
		}
		require.NoError(t, os.WriteFile(filepath.Join(dir, "empty-value.mcap"), empty, 0600))
		exec("set session sql_mode='STRICT_ALL_TABLES'")
		exec("create table width_other(mcap_data blob)")
		exec("insert into width_other values (unhex('AB'))")
		for _, kind := range []string{"char", "varchar"} {
			for width := 0; width <= 2; width++ {
				suffix := fmt.Sprintf("%s%d", kind, width)
				columnType := fmt.Sprintf("%s(%d)", kind, width)
				ext, dst, emptyExt := "ext_"+suffix, "dst_"+suffix, "empty_"+suffix
				schema := "(s " + columnType + ",nullable " + columnType + ")"
				externalSchema := strings.TrimSuffix(schema, ")") + ",mcap_data blob)"
				exec("create external table " + ext + externalSchema + " " + source("direct.mcap") + ",'topic'='/speed'}")
				exec("create table " + dst + schema)
				directLoad := "load data " + source("direct.mcap") + "} into table " + dst + " from '/speed'"
				otherRoute := ", into table width_other from '/camera'"
				count("select count(*) from "+ext, 2)
				count("select count(*) from (select mcap_data from "+ext+") u", 2)
				count("select count(*) from "+ext+" where nullable is null", 2)
				if width < 2 {
					var value string
					require.ErrorContains(t, conn.QueryRowContext(ctx, "select hex(s) from "+ext).Scan(&value), "MCAP")
					require.ErrorContains(t, conn.QueryRowContext(ctx, "select count(s) from "+ext).Scan(&invalid), "MCAP")
					fail(directLoad, "MCAP")
					count("select count(*) from "+dst, 0)
					fail(directLoad+otherRoute, "MCAP")
					count("select count(*) from "+dst, 0)
					count("select count(*) from width_other", 1)
				} else {
					check := " where hex(s)='5C4E' and nullable is null"
					count("select count(*) from "+ext+check, 1)
					exec(directLoad)
					count("select count(*) from "+dst+check, 1)
					count("select count(*) from "+dst+" where s='' and s is not null and nullable is null", 1)
					exec("truncate table " + dst)
					exec(directLoad + otherRoute)
					count("select count(*) from "+dst+check, 1)
					count("select count(*) from width_other", 3)
					exec("delete from width_other where hex(mcap_data)!='AB'")
					exec("truncate table " + dst)
				}
				exec("create external table " + emptyExt + schema + " " + source("empty-value.mcap") + ",'topic'='/speed'}")
				checkEmpty := " where s='' and s is not null and nullable is null"
				count("select count(*) from "+emptyExt+checkEmpty, 1)
				emptyLoad := "load data " + source("empty-value.mcap") + "} into table " + dst + " from '/speed'"
				exec(emptyLoad)
				count("select count(*) from "+dst+checkEmpty, 1)
				exec(emptyLoad + otherRoute)
				count("select count(*) from "+dst+checkEmpty, 2)
				count("select count(*) from width_other", 3)
				exec("delete from width_other where hex(mcap_data)!='AB'")
			}
		}
	})
}

// repeatMCAPMessages expands the independent direct fixture's data-section
// Message records without changing their channel IDs or values. Rebuild the
// terminators with optional CRCs and summary absent.
func repeatMCAPMessages(t *testing.T, recording []byte, repeats int) []byte {
	t.Helper()
	offset := 8 // leading magic
	firstMessage := -1
	for {
		require.LessOrEqual(t, offset+9, len(recording))
		opcode := recording[offset]
		if opcode == 0x0f { // DataEnd
			break
		}
		if opcode == 0x05 && firstMessage < 0 {
			firstMessage = offset
		}
		if firstMessage >= 0 {
			require.Equal(t, byte(0x05), opcode, "direct fixture must declare all channels before the messages")
		}
		size := binary.LittleEndian.Uint64(recording[offset+1 : offset+9])
		require.LessOrEqual(t, size, uint64(len(recording)-offset-9))
		offset += 9 + int(size)
	}
	require.Greater(t, firstMessage, 8)
	result := append([]byte(nil), recording[:firstMessage]...)
	for i := 0; i < repeats; i++ {
		result = append(result, recording[firstMessage:offset]...)
	}
	result = binary.LittleEndian.AppendUint64(append(result, 0x0f), 4)
	result = append(result, make([]byte, 4)...)
	result = binary.LittleEndian.AppendUint64(append(result, 0x02), 20)
	result = append(result, make([]byte, 20)...)
	return append(result, recording[:8]...)
}

func TestMCAPSQLUnsignedDecimalProjection(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		defer cleanupSQLIntegration(t, cn, "drop database if exists mcap_unsigned")
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		exec := func(query string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, query)
			require.NoError(t, err, query)
		}

		// The independent fixture has exactly one /a message. Drop its optional
		// CRC and summary, then rebuild the message extent for each input scalar.
		data, err := os.ReadFile(filepath.Join("..", "..", "sql", "colexec", "external", "testdata", "mcap", "routing", "matched", "a.mcap"))
		require.NoError(t, err)
		fixture := repeatMCAPMessages(t, data, 1)
		original := []byte(`{"x":5}`)
		start := bytes.Index(fixture, original)
		require.GreaterOrEqual(t, start, 31)
		require.Equal(t, byte(0x05), fixture[start-31])
		require.EqualValues(t, 22+len(original), binary.LittleEndian.Uint64(fixture[start-30:start-22]))
		path := filepath.Join(t.TempDir(), "decimal.mcap")
		writePayload := func(payload string) {
			t.Helper()
			file := append(bytes.Clone(fixture[:start]), payload...)
			file = append(file, fixture[start+len(original):]...)
			binary.LittleEndian.PutUint64(file[start-30:start-22], uint64(22+len(payload)))
			require.NoError(t, os.WriteFile(path, file, 0600))
		}
		writePayload(string(original))
		source := fmt.Sprintf("infile {'filepath'='%s','format'='mcap'", path)
		exec("create database mcap_unsigned")
		exec("use mcap_unsigned")
		for _, width := range []int{10, 30, 65} {
			exec(fmt.Sprintf("create external table u%d(x decimal(%d,2) unsigned) ", width, width) + source + ",'topic'='/a'}")
			exec(fmt.Sprintf("create external table s%d(x decimal(%d,2)) ", width, width) + source + ",'topic'='/a'}")
		}
		for _, tc := range []struct {
			payload, want string
			negative      bool
			null          bool
		}{
			{payload: `{"x":-1.25}`, want: "-1.25", negative: true},
			{payload: `{"x":"-1.25"}`, want: "-1.25", negative: true},
			{payload: `{"x":-0.0001}`, want: "0.00", negative: true},
			{payload: `{"x":"-1e-10"}`, want: "0.00", negative: true},
			{payload: `{"x":"-0x0e"}`, want: "-14.00", negative: true},
			{payload: `{"x":1.25}`, want: "1.25"},
			{payload: `{"x":"1.25"}`, want: "1.25"},
			{payload: `{"x":"1e-2"}`, want: "0.01"},
			{payload: `{"x":0}`, want: "0.00"},
			{payload: `{"x":-0.00}`, want: "0.00"},
			{payload: `{"x":"-0e2"}`, want: "0.00"},
			{payload: `{"x":"-0x0"}`, want: "0.00"},
			{payload: `{"x":null}`, null: true},
			{payload: `{}`, null: true},
		} {
			writePayload(tc.payload)
			for _, width := range []int{10, 30, 65} {
				var signed, unsigned sql.NullString
				require.NoError(t, conn.QueryRowContext(ctx, fmt.Sprintf("select x from s%d", width)).Scan(&signed), tc.payload)
				require.Equal(t, sql.NullString{String: tc.want, Valid: !tc.null}, signed, tc.payload)
				err := conn.QueryRowContext(ctx, fmt.Sprintf("select x from u%d", width)).Scan(&unsigned)
				if tc.negative {
					require.ErrorContains(t, err, "MCAP", "decimal(%d,2) unsigned, %s", width, tc.payload)
				} else {
					require.NoError(t, err, tc.payload)
					require.Equal(t, signed, unsigned, tc.payload)
				}
			}
		}
		// SELECT always validates the declared domain; LOAD must still deliver
		// the original text to the assignment cast, including lenient clipping.
		exec("create table dst(x decimal(10,2) unsigned)")
		writePayload(`{"x":-0.0001}`)
		load := "load data " + source + "} into table dst from '/a'"
		exec("set session sql_mode='STRICT_ALL_TABLES'")
		_, err = conn.ExecContext(ctx, load)
		require.ErrorContains(t, err, "Out of range value")
		var count int
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from dst").Scan(&count))
		require.Zero(t, count)
		exec("set session sql_mode=''")
		var value string
		require.ErrorContains(t, conn.QueryRowContext(ctx, "select x from u10").Scan(&value), "MCAP")
		exec(load)
		require.NoError(t, conn.QueryRowContext(ctx, "select x from dst").Scan(&value))
		require.Equal(t, "0.00", value)
	})
}

func TestMCAPSQLAdversarial(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		defer cleanupSQLIntegration(t, cn, "drop database if exists mcap_qa")
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		exec := func(query string) sql.Result {
			t.Helper()
			result, err := conn.ExecContext(ctx, query)
			require.NoError(t, err, query)
			return result
		}
		count := func(query string, expected int) {
			t.Helper()
			var n int
			require.NoError(t, conn.QueryRowContext(ctx, query).Scan(&n), query)
			require.Equal(t, expected, n, query)
		}
		dir := t.TempDir()
		direct, err := os.ReadFile(filepath.Join("..", "..", "sql", "colexec", "external", "testdata", "mcap", "direct.mcap"))
		require.NoError(t, err)
		path := filepath.Join(dir, "direct.mcap")
		require.NoError(t, os.WriteFile(path, direct, 0600))
		load := func(path string) string {
			return fmt.Sprintf("load data infile {'filepath'='%s','format'='mcap','allow_missing'='true'}", path)
		}
		exec("create database mcap_qa")
		exec("use mcap_qa")
		exec("create table speed_rows(speed int not null,s varchar(10),j json,mcap_sequence int unsigned,b bool,missing int,k int default 42,constraint qa_speed_check check(speed<19))")
		exec("create table camera_rows(missing int,mcap_data varbinary(3))")
		// Explicit list order reverses the destination and message orders.
		routes := " into table camera_rows from '/camera' (mcap_data,missing), into table speed_rows from '/speed' (missing,b,mcap_sequence,j,s,speed)"
		checkValues := func(repeats int) {
			t.Helper()
			count("select count(*) from speed_rows where speed=17 and mcap_sequence=4294967295 and hex(s)='5C4E' and json_type(j)='STRING' and json_unquote(j)='null' and b=true and missing is null and k=42", repeats)
			count("select count(*) from speed_rows where speed=18 and mcap_sequence=0 and s='' and s is not null and json_type(j)='ARRAY' and b=false and missing is null and k=42", repeats)
			count("select count(*) from speed_rows", 2*repeats)
			count("select count(*) from camera_rows where hex(mcap_data)='00FF30' and missing is null", repeats)
			count("select count(*) from camera_rows where mcap_data is not null and length(mcap_data)=0 and missing is null", repeats)
			count("select count(*) from camera_rows", 2*repeats)
		}
		exec(load(path) + routes)
		checkValues(1)

		// A mapped malformed JSON channel is readable as raw bytes, but
		// must fail when a destination requests decoded fields.
		exec("create table raw_rows(mcap_data blob)")
		exec("create table decoded_rows(malformed int)")
		exec(load(path) + " into table raw_rows from '/unselected'")
		count("select count(*) from raw_rows where hex(mcap_data)='7B226D616C666F726D6564223A'", 1)
		_, err = conn.ExecContext(ctx, load(path)+routes+", into table decoded_rows from '/unselected'")
		require.ErrorContains(t, err, "JSON decode")
		count("select count(*) from decoded_rows", 0)
		checkValues(1)

		// Publish several complete batches before a final-magic error. The
		// same prepared statement, repaired input, and fresh attempt must
		// load all rows exactly once.
		const repeats = 700
		bulkPath := filepath.Join(dir, "bulk.mcap")
		bulk := repeatMCAPMessages(t, direct, repeats)
		invalid := append([]byte(nil), bulk...)
		invalid[len(invalid)-1] ^= 1
		require.NoError(t, os.WriteFile(bulkPath, invalid, 0600))
		statement := load(bulkPath) + routes
		exec("prepare qa_bulk from '" + strings.ReplaceAll(statement, "'", "''") + "'")
		_, err = conn.ExecContext(ctx, "execute qa_bulk")
		require.ErrorContains(t, err, "final magic")
		checkValues(1)
		// Valid input with a constraint violation in the final batch must
		// also roll back the other target's writes.
		rejected := append([]byte(nil), bulk...)
		lastSpeed := bytes.LastIndex(rejected, []byte(`"speed":18`))
		require.Greater(t, lastSpeed, len(bulk)/2)
		copy(rejected[lastSpeed:], []byte(`"speed":19`))
		require.NoError(t, os.WriteFile(bulkPath, rejected, 0600))
		_, err = conn.ExecContext(ctx, "execute qa_bulk")
		require.ErrorContains(t, err, "qa_speed_check")
		checkValues(1)
		require.NoError(t, os.WriteFile(bulkPath, bulk, 0600))
		result := exec("execute qa_bulk")
		affected, err := result.RowsAffected()
		require.NoError(t, err)
		require.EqualValues(t, 4*repeats, affected)
		checkValues(repeats + 1)
		exec("deallocate prepare qa_bulk")
	})
}
