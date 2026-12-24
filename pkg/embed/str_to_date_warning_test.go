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
	"encoding/binary"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type mysqlWarningRow struct {
	Level   string
	Code    int
	Message string
}

// wireWarningSniffer wraps a TCP connection to capture the MySQL server
// terminator packet (OK or EOF) after each client command, exposing the exact
// wire warning_count without mocking the frontend or protocol layer.
type wireWarningSniffer struct {
	net.Conn
	mu          sync.Mutex
	readBuf     []byte
	lastPayload []byte
}

func (s *wireWarningSniffer) Write(p []byte) (int, error) {
	// Reset captured response packets on each new client command (seq == 0).
	if len(p) >= 4 && p[3] == 0 {
		s.mu.Lock()
		s.readBuf = s.readBuf[:0]
		s.lastPayload = nil
		s.mu.Unlock()
	}
	return s.Conn.Write(p)
}

func (s *wireWarningSniffer) Read(p []byte) (int, error) {
	n, err := s.Conn.Read(p)
	if n > 0 {
		s.mu.Lock()
		s.readBuf = append(s.readBuf, p[:n]...)
		for len(s.readBuf) >= 4 {
			pktLen := int(s.readBuf[0]) | int(s.readBuf[1])<<8 | int(s.readBuf[2])<<16
			if len(s.readBuf) < 4+pktLen {
				break
			}
			payload := make([]byte, pktLen)
			copy(payload, s.readBuf[4:4+pktLen])
			s.lastPayload = payload
			s.readBuf = s.readBuf[4+pktLen:]
		}
		s.mu.Unlock()
	}
	return n, err
}

func decodeLenEncInt(b []byte) (uint64, int, bool) {
	if len(b) == 0 {
		return 0, 0, false
	}
	switch {
	case b[0] < 0xfb:
		return uint64(b[0]), 1, true
	case b[0] == 0xfc && len(b) >= 3:
		return uint64(binary.LittleEndian.Uint16(b[1:3])), 3, true
	case b[0] == 0xfd && len(b) >= 4:
		return uint64(b[1]) | uint64(b[2])<<8 | uint64(b[3])<<16, 4, true
	case b[0] == 0xfe && len(b) >= 9:
		return binary.LittleEndian.Uint64(b[1:9]), 9, true
	default:
		return 0, 0, false
	}
}

func (s *wireWarningSniffer) lastWarningCount(t *testing.T) uint16 {
	t.Helper()
	s.mu.Lock()
	payload := append([]byte(nil), s.lastPayload...)
	s.mu.Unlock()
	require.NotEmpty(t, payload, "expected a MySQL terminator packet on the wire")
	switch {
	case payload[0] == 0xfe && len(payload) == 5:
		// Classic EOF packet: 0xfe, warnings(2), status_flags(2).
		return binary.LittleEndian.Uint16(payload[1:3])
	case (payload[0] == 0x00 || payload[0] == 0xfe) && len(payload) >= 7:
		// OK packet or CLIENT_DEPRECATE_EOF terminator: header(1), affected(lenenc), last_insert_id(lenenc), status(2), warnings(2).
		pos := 1
		_, n, ok := decodeLenEncInt(payload[pos:])
		require.True(t, ok, "malformed OK/EOF affected_rows: %x", payload)
		pos += n
		_, n, ok = decodeLenEncInt(payload[pos:])
		require.True(t, ok, "malformed OK/EOF last_insert_id: %x", payload)
		pos += n
		require.GreaterOrEqual(t, len(payload), pos+4, "truncated OK/EOF packet: %x", payload)
		return binary.LittleEndian.Uint16(payload[pos+2 : pos+4])
	default:
		t.Fatalf("unexpected MySQL terminator packet: %x", payload)
		return 0
	}
}

var strToDateSnifferSeq atomic.Uint64

func TestStrToDateInvalidWarning1411(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)

		var snifferMu sync.Mutex
		var sniffer *wireWarningSniffer
		dialNet := fmt.Sprintf("mo-str-to-date-warn-%d", strToDateSnifferSeq.Add(1))
		mysql.RegisterDialContext(dialNet, func(dialCtx context.Context, addr string) (net.Conn, error) {
			var d net.Dialer
			raw, dialErr := d.DialContext(dialCtx, "tcp", addr)
			if dialErr != nil {
				return nil, dialErr
			}
			wrapped := &wireWarningSniffer{Conn: raw}
			snifferMu.Lock()
			sniffer = wrapped
			snifferMu.Unlock()
			return wrapped, nil
		})
		defer mysql.DeregisterDialContext(dialNet)

		addr := fmt.Sprintf("127.0.0.1:%d", cn.GetServiceConfig().CN.Frontend.Port)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@%s(%s)/", dialNet, addr))
		require.NoError(t, err)
		db.SetMaxOpenConns(1)
		db.SetMaxIdleConns(1)
		t.Cleanup(func() { require.NoError(t, db.Close()) })

		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		getSniffer := func(t *testing.T) *wireWarningSniffer {
			t.Helper()
			snifferMu.Lock()
			defer snifferMu.Unlock()
			require.NotNil(t, sniffer)
			return sniffer
		}

		const dbName = "str_to_date_warn_1411_test"
		execOK := func(t *testing.T, q string) uint16 {
			t.Helper()
			_, execErr := conn.ExecContext(ctx, q)
			require.NoError(t, execErr, q)
			return getSniffer(t).lastWarningCount(t)
		}
		queryStrings := func(t *testing.T, q string) ([]sql.NullString, uint16) {
			t.Helper()
			var out []sql.NullString
			func() {
				rows, queryErr := conn.QueryContext(ctx, q)
				require.NoError(t, queryErr, q)
				defer rows.Close()
				for rows.Next() {
					var v sql.NullString
					require.NoError(t, rows.Scan(&v), q)
					out = append(out, v)
				}
				require.NoError(t, rows.Err(), q)
			}()
			return out, getSniffer(t).lastWarningCount(t)
		}
		showWarnings := func(t *testing.T) []mysqlWarningRow {
			t.Helper()
			rows, queryErr := conn.QueryContext(ctx, "SHOW WARNINGS")
			require.NoError(t, queryErr)
			defer rows.Close()
			var out []mysqlWarningRow
			for rows.Next() {
				var w mysqlWarningRow
				require.NoError(t, rows.Scan(&w.Level, &w.Code, &w.Message))
				out = append(out, w)
			}
			require.NoError(t, rows.Err())
			return out
		}

		execOK(t, "DROP DATABASE IF EXISTS "+dbName)
		execOK(t, "CREATE DATABASE "+dbName)
		defer func() {
			_, _ = conn.ExecContext(ctx, "SET sql_mode = DEFAULT")
			_, _ = conn.ExecContext(ctx, "SET max_error_count = DEFAULT")
			_, _ = conn.ExecContext(ctx, "DROP DATABASE IF EXISTS "+dbName)
		}()
		execOK(t, "USE "+dbName)

		// 1. Literal invalid SELECT inputs must NOT be swallowed by constant folding.
		for _, tc := range []struct {
			name    string
			query   string
			wantMsg string
		}{
			{"feb31", "SELECT STR_TO_DATE('2024-02-31', '%Y-%m-%d')", "Incorrect datetime value: '2024-02-31' for function str_to_date"},
			{"not_a_date", "SELECT STR_TO_DATE('not-a-date', '%Y-%m-%d')", "Incorrect datetime value: 'not-a-date' for function str_to_date"},
			{"month_out_of_range", "SELECT STR_TO_DATE('2024-13-01', '%Y-%m-%d')", "Incorrect datetime value: '2024-13-01' for function str_to_date"},
			{"invalid_datetime", "SELECT STR_TO_DATE('2024-02-30 10:30:45', '%Y-%m-%d %H:%i:%s')", "Incorrect datetime value: '2024-02-30 10:30:45' for function str_to_date"},
			{"invalid_time", "SELECT STR_TO_DATE('25:61:00', '%H:%i:%s')", "Incorrect datetime value: '25:61:00' for function str_to_date"},
			{"invalid_week", "SELECT STR_TO_DATE('2024-54-0', '%Y-%U-%w')", "Incorrect datetime value: '2024-54-0' for function str_to_date"},
			{"mismatched_week_year", "SELECT STR_TO_DATE('2024-09-1', '%X-%v-%w')", "Incorrect datetime value: '2024-09-1' for function str_to_date"},
			{"to_date_alias", "SELECT TO_DATE('2024-02-31', '%Y-%m-%d')", "Incorrect datetime value: '2024-02-31' for function str_to_date"},
		} {
			t.Run("literal_invalid/"+tc.name, func(t *testing.T) {
				vals, wireWarnings := queryStrings(t, tc.query)
				require.Len(t, vals, 1)
				require.False(t, vals[0].Valid, tc.query)
				require.EqualValues(t, 1, wireWarnings, tc.query)
				require.Equal(t, []mysqlWarningRow{
					{Level: "Warning", Code: 1411, Message: tc.wantMsg},
				}, showWarnings(t))
			})
		}

		// 2. Wrapped invalid literal must also preserve warning 1411.
		t.Run("wrapped_invalid_literal", func(t *testing.T) {
			vals, wireWarnings := queryStrings(t, "SELECT STR_TO_DATE('2024-02-31', '%Y-%m-%d') IS NULL")
			require.Len(t, vals, 1)
			require.True(t, vals[0].Valid)
			require.Equal(t, "1", vals[0].String)
			require.EqualValues(t, 1, wireWarnings)
			require.Equal(t, []mysqlWarningRow{
				{Level: "Warning", Code: 1411, Message: "Incorrect datetime value: '2024-02-31' for function str_to_date"},
			}, showWarnings(t))
		})

		// 3. Valid controls including #34802 weekday/week/ordinal directives & NULL inputs emit zero warnings.
		for _, tc := range []struct {
			name     string
			query    string
			wantNull bool
			wantVal  string
		}{
			{"valid_date", "SELECT STR_TO_DATE('2024-01-02', '%Y-%m-%d')", false, "2024-01-02"},
			{"valid_weekday_34802", "SELECT STR_TO_DATE('2024-02-29 Thursday', '%Y-%m-%d %W')", false, "2024-02-29"},
			{"valid_iso_week_34802", "SELECT STR_TO_DATE('2024-09-1', '%x-%v-%w')", false, "2024-02-26"},
			{"valid_ordinal_34802", "SELECT STR_TO_DATE('2024 060', '%Y %j')", false, "2024-02-29"},
			{"null_input", "SELECT STR_TO_DATE(NULL, '%Y-%m-%d')", true, ""},
			{"null_format", "SELECT STR_TO_DATE('2024-02-31', NULL)", true, ""},
		} {
			t.Run("valid_or_null/"+tc.name, func(t *testing.T) {
				vals, wireWarnings := queryStrings(t, tc.query)
				require.Len(t, vals, 1)
				if tc.wantNull {
					require.False(t, vals[0].Valid, tc.query)
				} else {
					require.True(t, vals[0].Valid, tc.query)
					require.Equal(t, tc.wantVal, vals[0].String, tc.query)
				}
				require.EqualValues(t, 0, wireWarnings, tc.query)
				require.Empty(t, showWarnings(t), tc.query)
			})
		}

		// 4. Trailing text warning 1292 and UTF-8 128-byte boundary (#30526).
		t.Run("trailing_text_and_utf8_bounds", func(t *testing.T) {
			vals, wireWarnings := queryStrings(t, "SELECT STR_TO_DATE('2024-01-02xyz', '%Y-%m-%d')")
			require.Len(t, vals, 1)
			require.True(t, vals[0].Valid)
			require.Equal(t, "2024-01-02", vals[0].String)
			require.EqualValues(t, 1, wireWarnings)
			require.Equal(t, []mysqlWarningRow{
				{Level: "Warning", Code: 1292, Message: "Truncated incorrect date value: '2024-01-02xyz'"},
			}, showWarnings(t))

			vals, wireWarnings = queryStrings(t, "SELECT STR_TO_DATE('2024-01-02 10:30:45xyz', '%Y-%m-%d %H:%i:%s')")
			require.Len(t, vals, 1)
			require.Equal(t, "2024-01-02 10:30:45", vals[0].String)
			require.EqualValues(t, 1, wireWarnings)
			require.Equal(t, []mysqlWarningRow{
				{Level: "Warning", Code: 1292, Message: "Truncated incorrect datetime value: '2024-01-02 10:30:45xyz'"},
			}, showWarnings(t))

			vals, wireWarnings = queryStrings(t, "SELECT STR_TO_DATE('10:30:45xyz', '%H:%i:%s')")
			require.Len(t, vals, 1)
			require.Equal(t, "10:30:45", vals[0].String)
			require.EqualValues(t, 1, wireWarnings)
			require.Equal(t, []mysqlWarningRow{
				{Level: "Warning", Code: 1292, Message: "Truncated incorrect time value: '10:30:45xyz'"},
			}, showWarnings(t))

			vals, wireWarnings = queryStrings(t, "SELECT STR_TO_DATE(REPEAT('界', 43), '%Y-%m-%d')")
			require.Len(t, vals, 1)
			require.False(t, vals[0].Valid)
			require.EqualValues(t, 1, wireWarnings)
			ws := showWarnings(t)
			require.Equal(t, []mysqlWarningRow{
				{Level: "Warning", Code: 1411, Message: "Incorrect datetime value: '" + strings.Repeat("界", 42) + "' for function str_to_date"},
			}, ws)
			require.True(t, utf8.ValidString(ws[0].Message))

			vals, wireWarnings = queryStrings(t, "SELECT STR_TO_DATE(CONCAT('a', REPEAT('😀', 32)), '%Y-%m-%d')")
			require.Len(t, vals, 1)
			require.False(t, vals[0].Valid)
			require.EqualValues(t, 1, wireWarnings)
			ws = showWarnings(t)
			require.Equal(t, []mysqlWarningRow{
				{Level: "Warning", Code: 1411, Message: "Incorrect datetime value: 'a" + strings.Repeat("😀", 31) + "' for function str_to_date"},
			}, ws)
			require.True(t, utf8.ValidString(ws[0].Message))
		})

		// 5. Table column/vector inputs, multi-row constant guard, dynamic formats, CASE, max_error_count=0, prepared reuse.
		execOK(t, "CREATE TABLE rows_t (id INT PRIMARY KEY, raw VARCHAR(64), fmt VARCHAR(32))")
		execOK(t, "INSERT INTO rows_t VALUES (1, '2024-02-31', '%Y-%m-%d'), (2, '2024-01-02', '%Y-%m-%d'), (3, NULL, '%Y-%m-%d'), (4, '2024-01-02xyz', '%Y-%m-%d')")

		t.Run("column_vector_and_dynamic_format", func(t *testing.T) {
			vals, wireWarnings := queryStrings(t, "SELECT STR_TO_DATE(raw, '%Y-%m-%d') FROM rows_t ORDER BY id")
			require.Equal(t, []sql.NullString{
				{Valid: false},
				{String: "2024-01-02", Valid: true},
				{Valid: false},
				{String: "2024-01-02", Valid: true},
			}, vals)
			require.EqualValues(t, 2, wireWarnings)
			require.Equal(t, []mysqlWarningRow{
				{Level: "Warning", Code: 1411, Message: "Incorrect datetime value: '2024-02-31' for function str_to_date"},
				{Level: "Warning", Code: 1292, Message: "Truncated incorrect date value: '2024-01-02xyz'"},
			}, showWarnings(t))

			// Dynamic format typing from #34802 stays DATETIME(6) while still emitting 1411/1292.
			vals, wireWarnings = queryStrings(t, "SELECT STR_TO_DATE(raw, fmt) FROM rows_t ORDER BY id")
			require.Len(t, vals, 4)
			require.False(t, vals[0].Valid)
			require.True(t, vals[1].Valid)
			require.Equal(t, "2024-01-02 00:00:00.000000", vals[1].String)
			require.False(t, vals[2].Valid)
			require.True(t, vals[3].Valid)
			require.Equal(t, "2024-01-02 00:00:00.000000", vals[3].String)
			require.EqualValues(t, 2, wireWarnings)
			require.Equal(t, []mysqlWarningRow{
				{Level: "Warning", Code: 1411, Message: "Incorrect datetime value: '2024-02-31' for function str_to_date"},
				{Level: "Warning", Code: 1292, Message: "Truncated incorrect datetime value: '2024-01-02xyz'"},
			}, showWarnings(t))
		})

		t.Run("multi_row_constant_and_case_and_max_error_count", func(t *testing.T) {
			vals, wireWarnings := queryStrings(t, "SELECT STR_TO_DATE('2024-02-31', '%Y-%m-%d') FROM rows_t ORDER BY id")
			require.Len(t, vals, 4)
			for _, v := range vals {
				require.False(t, v.Valid)
			}
			require.EqualValues(t, 4, wireWarnings)
			require.Len(t, showWarnings(t), 4)

			// Inactive CASE branches must not emit warnings.
			vals, wireWarnings = queryStrings(t, "SELECT CASE WHEN id = 2 THEN STR_TO_DATE(raw, '%Y-%m-%d') ELSE NULL END FROM rows_t ORDER BY id")
			require.Equal(t, []sql.NullString{
				{Valid: false},
				{String: "2024-01-02", Valid: true},
				{Valid: false},
				{Valid: false},
			}, vals)
			require.EqualValues(t, 0, wireWarnings)
			require.Empty(t, showWarnings(t))

			// max_error_count=0 still reports wire warning_count while retaining zero warning rows.
			execOK(t, "SET max_error_count = 0")
			vals, wireWarnings = queryStrings(t, "SELECT STR_TO_DATE('2024-02-31', '%Y-%m-%d') FROM rows_t ORDER BY id")
			require.Len(t, vals, 4)
			require.EqualValues(t, 4, wireWarnings)
			require.Empty(t, showWarnings(t))
			execOK(t, "SET max_error_count = DEFAULT")
		})

		t.Run("prepared_statement_reuse", func(t *testing.T) {
			execOK(t, `PREPARE st_date_warn FROM "SELECT STR_TO_DATE(?, '%Y-%m-%d') FROM rows_t ORDER BY id"`)
			defer func() {
				_, _ = conn.ExecContext(ctx, "DEALLOCATE PREPARE st_date_warn")
			}()
			execOK(t, "SET @p_val = '2024-02-31'")
			vals, wireWarnings := queryStrings(t, "EXECUTE st_date_warn USING @p_val")
			require.Len(t, vals, 4)
			for _, v := range vals {
				require.False(t, v.Valid)
			}
			require.EqualValues(t, 4, wireWarnings)
			require.Len(t, showWarnings(t), 4)

			execOK(t, "SET @p_val = '2024-01-02'")
			vals, wireWarnings = queryStrings(t, "EXECUTE st_date_warn USING @p_val")
			require.Len(t, vals, 4)
			for _, v := range vals {
				require.True(t, v.Valid)
				require.Equal(t, "2024-01-02", v.String)
			}
			require.EqualValues(t, 0, wireWarnings)
			require.Empty(t, showWarnings(t))

			execOK(t, "SET @p_val = '2024-02-31'")
			_, wireWarnings = queryStrings(t, "EXECUTE st_date_warn USING @p_val")
			require.EqualValues(t, 4, wireWarnings)
			require.Len(t, showWarnings(t), 4)
		})

		// 6. DML: strict vs INSERT IGNORE vs non-strict, NOT NULL rejection, and ENUM strict-write preservation.
		t.Run("dml_strict_ignore_nonstrict_and_enum_guard", func(t *testing.T) {
			execOK(t, "CREATE TABLE dml_null (id INT PRIMARY KEY, d DATE NULL)")
			execOK(t, "CREATE TABLE dml_nn (id INT PRIMARY KEY, d DATE NOT NULL)")
			execOK(t, "CREATE TABLE dml_enum (id INT PRIMARY KEY, e ENUM('a', 'b'), d DATE NULL)")

			// Default strict mode on nullable column: returns NULL + warning 1411 (matching #30373/#30526).
			wireWarnings := execOK(t, "INSERT INTO dml_null VALUES (1, STR_TO_DATE('2024-02-31', '%Y-%m-%d'))")
			require.EqualValues(t, 1, wireWarnings)
			require.Equal(t, []mysqlWarningRow{
				{Level: "Warning", Code: 1411, Message: "Incorrect datetime value: '2024-02-31' for function str_to_date"},
			}, showWarnings(t))

			// INSERT IGNORE on nullable column: returns NULL + warning 1411.
			wireWarnings = execOK(t, "INSERT IGNORE INTO dml_null VALUES (2, STR_TO_DATE('not-a-date', '%Y-%m-%d'))")
			require.EqualValues(t, 1, wireWarnings)
			require.Equal(t, []mysqlWarningRow{
				{Level: "Warning", Code: 1411, Message: "Incorrect datetime value: 'not-a-date' for function str_to_date"},
			}, showWarnings(t))

			// Non-strict mode on nullable column: returns NULL + warning 1411.
			execOK(t, "SET sql_mode = ''")
			wireWarnings = execOK(t, "INSERT INTO dml_null VALUES (3, STR_TO_DATE('2024-13-40', '%Y-%m-%d'))")
			require.EqualValues(t, 1, wireWarnings)
			require.Equal(t, []mysqlWarningRow{
				{Level: "Warning", Code: 1411, Message: "Incorrect datetime value: '2024-13-40' for function str_to_date"},
			}, showWarnings(t))
			execOK(t, "SET sql_mode = DEFAULT")

			vals, _ := queryStrings(t, "SELECT d FROM dml_null ORDER BY id")
			require.Equal(t, []sql.NullString{{Valid: false}, {Valid: false}, {Valid: false}}, vals)

			// Strict NOT NULL rejects NULL from invalid STR_TO_DATE.
			_, err := conn.ExecContext(ctx, "INSERT INTO dml_nn VALUES (1, STR_TO_DATE('2024-02-31', '%Y-%m-%d'))")
			require.Error(t, err)
			require.Contains(t, strings.ToLower(err.Error()), "cannot be null")
			cnt, _ := queryStrings(t, "SELECT COUNT(*) FROM dml_nn")
			require.Equal(t, []sql.NullString{{String: "0", Valid: true}}, cnt)

			// Strict ENUM column in the same statement as STR_TO_DATE must remain rejected (1265).
			_, err = conn.ExecContext(ctx, "INSERT INTO dml_enum VALUES (1, 'invalid_enum', STR_TO_DATE('2024-01-02', '%Y-%m-%d'))")
			require.Error(t, err)
			var mysqlErr *mysql.MySQLError
			require.ErrorAs(t, err, &mysqlErr)
			require.EqualValues(t, 1265, mysqlErr.Number)
		})

		// 7. Boolean AND/OR short-circuiting must suppress warnings on skipped rows and constants.
		t.Run("boolean_short_circuit_and_or", func(t *testing.T) {
			// Per-row OR short-circuit: row 1 (id=1, raw='2024-02-31') skips RHS, only row 4 ('2024-01-02xyz') warns 1292.
			vals, wireWarnings := queryStrings(t, "SELECT (id = 1) OR (STR_TO_DATE(raw, '%Y-%m-%d') IS NOT NULL) FROM rows_t ORDER BY id")
			require.Equal(t, []sql.NullString{
				{String: "1", Valid: true},
				{String: "1", Valid: true},
				{String: "0", Valid: true},
				{String: "1", Valid: true},
			}, vals)
			require.EqualValues(t, 1, wireWarnings)
			require.Equal(t, []mysqlWarningRow{
				{Level: "Warning", Code: 1292, Message: "Truncated incorrect date value: '2024-01-02xyz'"},
			}, showWarnings(t))

			// Per-row AND short-circuit: only row 2 (id=2, valid date) evaluates RHS -> 0 warnings.
			vals, wireWarnings = queryStrings(t, "SELECT (id = 2) AND (STR_TO_DATE(raw, '%Y-%m-%d') IS NOT NULL) FROM rows_t ORDER BY id")
			require.Equal(t, []sql.NullString{
				{String: "0", Valid: true},
				{String: "1", Valid: true},
				{String: "0", Valid: true},
				{String: "0", Valid: true},
			}, vals)
			require.EqualValues(t, 0, wireWarnings)
			require.Empty(t, showWarnings(t))

			// WHERE disjunction short-circuit: row 1 skips RHS, only row 4 emits 1292.
			vals, wireWarnings = queryStrings(t, "SELECT id FROM rows_t WHERE (id = 1) OR (STR_TO_DATE(raw, '%Y-%m-%d') IS NOT NULL) ORDER BY id")
			require.Equal(t, []sql.NullString{
				{String: "1", Valid: true},
				{String: "2", Valid: true},
				{String: "4", Valid: true},
			}, vals)
			require.EqualValues(t, 1, wireWarnings)
			require.Equal(t, []mysqlWarningRow{
				{Level: "Warning", Code: 1292, Message: "Truncated incorrect date value: '2024-01-02xyz'"},
			}, showWarnings(t))

			// 3-valued NULL LHS in AND must still evaluate RHS (NULL AND FALSE = FALSE) while FALSE LHS skips RHS.
			vals, wireWarnings = queryStrings(t, "SELECT (CASE WHEN id = 1 THEN NULL WHEN id = 4 THEN FALSE ELSE TRUE END) AND (STR_TO_DATE(raw, '%Y-%m-%d') IS NOT NULL) FROM rows_t ORDER BY id")
			require.Equal(t, []sql.NullString{
				{String: "0", Valid: true},
				{String: "1", Valid: true},
				{String: "0", Valid: true},
				{String: "0", Valid: true},
			}, vals)
			require.EqualValues(t, 1, wireWarnings)
			require.Equal(t, []mysqlWarningRow{
				{Level: "Warning", Code: 1411, Message: "Incorrect datetime value: '2024-02-31' for function str_to_date"},
			}, showWarnings(t))

			// Constant short-circuit: FALSE AND / TRUE OR suppress warnings; TRUE AND / NULL AND / LHS-first AND preserve 1411.
			vals, wireWarnings = queryStrings(t, "SELECT FALSE AND (STR_TO_DATE('2024-02-31', '%Y-%m-%d') IS NOT NULL)")
			require.Equal(t, []sql.NullString{{String: "0", Valid: true}}, vals)
			require.EqualValues(t, 0, wireWarnings)
			require.Empty(t, showWarnings(t))

			vals, wireWarnings = queryStrings(t, "SELECT TRUE OR (STR_TO_DATE('2024-02-31', '%Y-%m-%d') IS NOT NULL)")
			require.Equal(t, []sql.NullString{{String: "1", Valid: true}}, vals)
			require.EqualValues(t, 0, wireWarnings)
			require.Empty(t, showWarnings(t))

			vals, wireWarnings = queryStrings(t, "SELECT TRUE AND (STR_TO_DATE('2024-02-31', '%Y-%m-%d') IS NOT NULL)")
			require.Equal(t, []sql.NullString{{String: "0", Valid: true}}, vals)
			require.EqualValues(t, 1, wireWarnings)
			require.Equal(t, []mysqlWarningRow{
				{Level: "Warning", Code: 1411, Message: "Incorrect datetime value: '2024-02-31' for function str_to_date"},
			}, showWarnings(t))

			vals, wireWarnings = queryStrings(t, "SELECT NULL AND (STR_TO_DATE('2024-02-31', '%Y-%m-%d') IS NOT NULL)")
			require.Equal(t, []sql.NullString{{String: "0", Valid: true}}, vals)
			require.EqualValues(t, 1, wireWarnings)
			require.Equal(t, []mysqlWarningRow{
				{Level: "Warning", Code: 1411, Message: "Incorrect datetime value: '2024-02-31' for function str_to_date"},
			}, showWarnings(t))

			vals, wireWarnings = queryStrings(t, "SELECT (STR_TO_DATE('2024-02-31', '%Y-%m-%d') IS NOT NULL) AND FALSE")
			require.Equal(t, []sql.NullString{{String: "0", Valid: true}}, vals)
			require.EqualValues(t, 1, wireWarnings)
			require.Equal(t, []mysqlWarningRow{
				{Level: "Warning", Code: 1411, Message: "Incorrect datetime value: '2024-02-31' for function str_to_date"},
			}, showWarnings(t))

			// Prepared statement reuse toggling short-circuiting parameter.
			execOK(t, `PREPARE st_sc_warn FROM "SELECT ? AND (STR_TO_DATE('2024-02-31', '%Y-%m-%d') IS NOT NULL) FROM rows_t ORDER BY id"`)
			defer func() {
				_, _ = conn.ExecContext(ctx, "DEALLOCATE PREPARE st_sc_warn")
			}()
			execOK(t, "SET @sc_b = FALSE")
			vals, wireWarnings = queryStrings(t, "EXECUTE st_sc_warn USING @sc_b")
			require.Equal(t, []sql.NullString{
				{String: "0", Valid: true},
				{String: "0", Valid: true},
				{String: "0", Valid: true},
				{String: "0", Valid: true},
			}, vals)
			require.EqualValues(t, 0, wireWarnings)
			require.Empty(t, showWarnings(t))

			execOK(t, "SET @sc_b = TRUE")
			_, wireWarnings = queryStrings(t, "EXECUTE st_sc_warn USING @sc_b")
			require.EqualValues(t, 4, wireWarnings)
			require.Len(t, showWarnings(t), 4)

			execOK(t, "SET @sc_b = FALSE")
			_, wireWarnings = queryStrings(t, "EXECUTE st_sc_warn USING @sc_b")
			require.EqualValues(t, 0, wireWarnings)
			require.Empty(t, showWarnings(t))
		})

		// 8. Persisted table scan filters with zero-column / nested STR_TO_DATE must not publish metadata-time zonemap warnings.
		t.Run("persisted_zonemap_no_spurious_warnings", func(t *testing.T) {
			execOK(t, "CREATE TABLE zm_t (id INT PRIMARY KEY, d DATETIME)")
			execOK(t, "INSERT INTO zm_t VALUES (1, '2024-01-01 00:00:00'), (2, '2024-01-02 00:00:00'), (3, '2024-01-03 00:00:00')")
			execOK(t, "SELECT mo_ctl('dn', 'flush', '"+dbName+".zm_t')")

			// Zero-column diagnostic predicate: exactly 1 warning per scanned row (3, not 4).
			vals, wireWarnings := queryStrings(t, "SELECT id FROM zm_t WHERE STR_TO_DATE('2024-02-31', '%Y-%m-%d') IS NULL ORDER BY id")
			require.Equal(t, []sql.NullString{
				{String: "1", Valid: true},
				{String: "2", Valid: true},
				{String: "3", Valid: true},
			}, vals)
			require.EqualValues(t, 3, wireWarnings)
			require.Len(t, showWarnings(t), 3)

			// Pruned block with zero-column diagnostic conjunct: 0 rows scanned -> 0 warnings!
			vals, wireWarnings = queryStrings(t, "SELECT id FROM zm_t WHERE id = 999 AND STR_TO_DATE('2024-02-31', '%Y-%m-%d') IS NULL ORDER BY id")
			require.Empty(t, vals)
			require.EqualValues(t, 0, wireWarnings)
			require.Empty(t, showWarnings(t))

			// Nested CAST(STR_TO_DATE(...)) invalid: exactly 3 row warnings (not 4).
			vals, wireWarnings = queryStrings(t, "SELECT id FROM zm_t WHERE d = CAST(STR_TO_DATE('2024-02-31', '%Y-%m-%d') AS DATETIME) ORDER BY id")
			require.Empty(t, vals)
			require.EqualValues(t, 3, wireWarnings)
			require.Len(t, showWarnings(t), 3)

			// Nested CAST(STR_TO_DATE(...)) truncated out-of-range: must NOT prune block or double-count (exactly 3 warnings 1292).
			vals, wireWarnings = queryStrings(t, "SELECT id FROM zm_t WHERE d = CAST(STR_TO_DATE('2024-02-02xyz', '%Y-%m-%d') AS DATETIME) ORDER BY id")
			require.Empty(t, vals)
			require.EqualValues(t, 3, wireWarnings)
			ws := showWarnings(t)
			require.Len(t, ws, 3)
			require.Equal(t, 1292, ws[0].Code)

			// Valid control: still returns matching row with 0 warnings.
			vals, wireWarnings = queryStrings(t, "SELECT id FROM zm_t WHERE d = CAST(STR_TO_DATE('2024-01-02', '%Y-%m-%d') AS DATETIME) ORDER BY id")
			require.Equal(t, []sql.NullString{{String: "2", Valid: true}}, vals)
			require.EqualValues(t, 0, wireWarnings)
			require.Empty(t, showWarnings(t))
		})

		// 9. WHERE conjunct ordering: expensive guard (LIKE) before STR_TO_DATE must not be cost-reordered behind STR_TO_DATE.
		t.Run("where_conjunct_order_expensive_guard_before_str_to_date", func(t *testing.T) {
			execOK(t, "CREATE TABLE r3_order_t (id INT PRIMARY KEY, raw VARCHAR(64))")
			execOK(t, "INSERT INTO r3_order_t VALUES (1, '2024-02-31'), (2, 'not-a-date'), (3, '2024-01-02xyz'), (4, 'needle-bad'), (5, NULL)")
			execOK(t, "SELECT mo_ctl('dn', 'flush', '"+dbName+".r3_order_t')")
			// Warm scan statistics on flushed table.
			_, _ = queryStrings(t, "SELECT COUNT(*) FROM r3_order_t")

			// All rows rejected by LIKE guard -> 0 warnings (must not emit 1411/1292 for rejected rows).
			vals, wireWarnings := queryStrings(t, "SELECT raw FROM r3_order_t WHERE raw LIKE '%no-such-needle%' AND STR_TO_DATE(raw, '%Y-%m-%d') IS NULL")
			require.Empty(t, vals)
			require.EqualValues(t, 0, wireWarnings)
			require.Empty(t, showWarnings(t))

			// Verify EXPLAIN keeps LIKE ahead of STR_TO_DATE IS NULL in scan Filter Cond.
			explainRows, _ := queryStrings(t, "EXPLAIN SELECT raw FROM r3_order_t WHERE raw LIKE '%no-such-needle%' AND STR_TO_DATE(raw, '%Y-%m-%d') IS NULL")
			var explainLines []string
			for _, r := range explainRows {
				if r.Valid {
					explainLines = append(explainLines, r.String)
				}
			}
			explainText := strings.ToLower(strings.Join(explainLines, "\n"))
			likeIdx := strings.Index(explainText, "like")
			stdIdx := strings.Index(explainText, "str_to_date(")
			require.GreaterOrEqual(t, likeIdx, 0, explainText)
			require.Greater(t, stdIdx, likeIdx, "LIKE guard must remain before STR_TO_DATE in scan filter order:\n%s", explainText)

			// Exactly 1 row matches LIKE '%needle%' -> exactly 1 warning 1411 for 'needle-bad'.
			vals, wireWarnings = queryStrings(t, "SELECT raw FROM r3_order_t WHERE raw LIKE '%needle%' AND STR_TO_DATE(raw, '%Y-%m-%d') IS NULL")
			require.Equal(t, []sql.NullString{{String: "needle-bad", Valid: true}}, vals)
			require.EqualValues(t, 1, wireWarnings)
			require.Equal(t, []mysqlWarningRow{
				{Level: "Warning", Code: 1411, Message: "Incorrect datetime value: 'needle-bad' for function str_to_date"},
			}, showWarnings(t))

			// Trailing 1292 analogue: LIKE '%xyz%' matches only row 3 -> exactly 1 warning 1292.
			vals, wireWarnings = queryStrings(t, "SELECT raw FROM r3_order_t WHERE raw LIKE '%xyz%' AND STR_TO_DATE(raw, '%Y-%m-%d') IS NOT NULL")
			require.Equal(t, []sql.NullString{{String: "2024-01-02xyz", Valid: true}}, vals)
			require.EqualValues(t, 1, wireWarnings)
			require.Equal(t, []mysqlWarningRow{
				{Level: "Warning", Code: 1292, Message: "Truncated incorrect date value: '2024-01-02xyz'"},
			}, showWarnings(t))

			// No-stats control on un-flushed table.
			execOK(t, "CREATE TABLE r3_order_nostats_t (id INT PRIMARY KEY, raw VARCHAR(64))")
			execOK(t, "INSERT INTO r3_order_nostats_t VALUES (1, '2024-02-31'), (2, 'not-a-date')")
			vals, wireWarnings = queryStrings(t, "SELECT raw FROM r3_order_nostats_t WHERE raw LIKE '%no-such-needle%' AND STR_TO_DATE(raw, '%Y-%m-%d') IS NULL")
			require.Empty(t, vals)
			require.EqualValues(t, 0, wireWarnings)
			require.Empty(t, showWarnings(t))
		})

		// 10. Non-covering secondary index lookup must not duplicate STR_TO_DATE residual onto index scan.
		t.Run("secondary_index_non_covering_no_duplicate_warnings", func(t *testing.T) {
			execOK(t, "CREATE TABLE r3_dup_t (id INT PRIMARY KEY, k INT NOT NULL, payload VARCHAR(64), UNIQUE KEY uk_k (k))")
			execOK(t, "INSERT INTO r3_dup_t VALUES (1, 7, 'payload'), (2, 8, 'other')")

			// Single matching row via non-covering unique index: exactly 1 warning 1411 (not 2).
			vals, wireWarnings := queryStrings(t, "SELECT payload FROM r3_dup_t FORCE INDEX(uk_k) WHERE k = 7 AND STR_TO_DATE('2024-02-31', '%Y-%m-%d') IS NULL")
			require.Equal(t, []sql.NullString{{String: "payload", Valid: true}}, vals)
			require.EqualValues(t, 1, wireWarnings)
			require.Equal(t, []mysqlWarningRow{
				{Level: "Warning", Code: 1411, Message: "Incorrect datetime value: '2024-02-31' for function str_to_date"},
			}, showWarnings(t))

			// Confirm FORCE INDEX(uk_k) uses index join and places str_to_date( on only one scan.
			explainRows, _ := queryStrings(t, "EXPLAIN SELECT payload FROM r3_dup_t FORCE INDEX(uk_k) WHERE k = 7 AND STR_TO_DATE('2024-02-31', '%Y-%m-%d') IS NULL")
			var explainLines []string
			for _, r := range explainRows {
				if r.Valid {
					explainLines = append(explainLines, r.String)
				}
			}
			explainText := strings.ToLower(strings.Join(explainLines, "\n"))
			require.Contains(t, explainText, "uk_k", explainText)
			require.Equal(t, 1, strings.Count(explainText, "str_to_date("), "diagnostic residual must not be copied onto both index and base scans:\n%s", explainText)

			// No-index contrast produces the exact same result and warning count.
			vals, wireWarnings = queryStrings(t, "SELECT payload FROM r3_dup_t IGNORE INDEX(uk_k) WHERE k = 7 AND STR_TO_DATE('2024-02-31', '%Y-%m-%d') IS NULL")
			require.Equal(t, []sql.NullString{{String: "payload", Valid: true}}, vals)
			require.EqualValues(t, 1, wireWarnings)
			require.Equal(t, []mysqlWarningRow{
				{Level: "Warning", Code: 1411, Message: "Incorrect datetime value: '2024-02-31' for function str_to_date"},
			}, showWarnings(t))

			// Trailing 1292 on single matching row via non-covering unique index: exactly 1 warning 1292.
			vals, wireWarnings = queryStrings(t, "SELECT payload FROM r3_dup_t FORCE INDEX(uk_k) WHERE k = 7 AND STR_TO_DATE('2024-01-02xyz', '%Y-%m-%d') IS NOT NULL")
			require.Equal(t, []sql.NullString{{String: "payload", Valid: true}}, vals)
			require.EqualValues(t, 1, wireWarnings)
			require.Equal(t, []mysqlWarningRow{
				{Level: "Warning", Code: 1292, Message: "Truncated incorrect date value: '2024-01-02xyz'"},
			}, showWarnings(t))

			// Non-matching key on non-covering unique index: 0 rows, 0 warnings.
			vals, wireWarnings = queryStrings(t, "SELECT payload FROM r3_dup_t FORCE INDEX(uk_k) WHERE k = 999 AND STR_TO_DATE('2024-02-31', '%Y-%m-%d') IS NULL")
			require.Empty(t, vals)
			require.EqualValues(t, 0, wireWarnings)
			require.Empty(t, showWarnings(t))

			// Covering index lookup (base scan replaced): still exactly 1 warning 1411.
			vals, wireWarnings = queryStrings(t, "SELECT id FROM r3_dup_t FORCE INDEX(uk_k) WHERE k = 7 AND STR_TO_DATE('2024-02-31', '%Y-%m-%d') IS NULL")
			require.Equal(t, []sql.NullString{{String: "1", Valid: true}}, vals)
			require.EqualValues(t, 1, wireWarnings)
			require.Equal(t, []mysqlWarningRow{
				{Level: "Warning", Code: 1411, Message: "Incorrect datetime value: '2024-02-31' for function str_to_date"},
			}, showWarnings(t))

			// Correlated scalar subquery diagnostic control: matched rows warn once, unmatched rows stay guarded (0 warnings).
			vals, wireWarnings = queryStrings(t, "SELECT (SELECT STR_TO_DATE(r3_dup_t.payload, '%Y-%m-%d') FROM r3_dup_t s WHERE s.id = r3_dup_t.id) FROM r3_dup_t ORDER BY id")
			require.Equal(t, []sql.NullString{{Valid: false}, {Valid: false}}, vals)
			require.EqualValues(t, 2, wireWarnings)
			require.Equal(t, []mysqlWarningRow{
				{Level: "Warning", Code: 1411, Message: "Incorrect datetime value: 'payload' for function str_to_date"},
				{Level: "Warning", Code: 1411, Message: "Incorrect datetime value: 'other' for function str_to_date"},
			}, showWarnings(t))

			vals, wireWarnings = queryStrings(t, "SELECT (SELECT STR_TO_DATE(r3_dup_t.payload, '%Y-%m-%d') FROM r3_dup_t s WHERE s.id = r3_dup_t.id AND s.id = 1) FROM r3_dup_t ORDER BY id")
			require.Equal(t, []sql.NullString{{Valid: false}, {Valid: false}}, vals)
			require.EqualValues(t, 1, wireWarnings)
			require.Equal(t, []mysqlWarningRow{
				{Level: "Warning", Code: 1411, Message: "Incorrect datetime value: 'payload' for function str_to_date"},
			}, showWarnings(t))
		})

		// 11. Composite PK non-leading paired-range guards around STR_TO_DATE must keep original evaluation order.
		t.Run("composite_pk_range_guard_order_preserved", func(t *testing.T) {
			execOK(t, "CREATE TABLE r4_range_order_t (a BIGINT, b BIGINT, raw VARCHAR(64), PRIMARY KEY(a, b))")
			execOK(t, "INSERT INTO r4_range_order_t VALUES (1, 5, '2024-02-31'), (1, 20, 'not-a-date')")

			// Unflushed mixed batch: b=20 is rejected by first guard (b <= 10) before STR_TO_DATE -> exactly 1 warning 1411.
			vals, wireWarnings := queryStrings(t, "SELECT b FROM r4_range_order_t WHERE b <= 10 AND STR_TO_DATE(raw, '%Y-%m-%d') IS NULL AND b >= 1")
			require.Equal(t, []sql.NullString{{String: "5", Valid: true}}, vals)
			require.EqualValues(t, 1, wireWarnings)
			require.Equal(t, []mysqlWarningRow{
				{Level: "Warning", Code: 1411, Message: "Incorrect datetime value: '2024-02-31' for function str_to_date"},
			}, showWarnings(t))

			// Verify EXPLAIN keeps <= before str_to_date(.
			explainRows, _ := queryStrings(t, "EXPLAIN SELECT b FROM r4_range_order_t WHERE b <= 10 AND STR_TO_DATE(raw, '%Y-%m-%d') IS NULL AND b >= 1")
			var explainLines []string
			for _, r := range explainRows {
				if r.Valid {
					explainLines = append(explainLines, r.String)
				}
			}
			explainText := strings.ToLower(strings.Join(explainLines, "\n"))
			leIdx := strings.Index(explainText, "<=")
			stdIdx := strings.Index(explainText, "str_to_date(")
			require.GreaterOrEqual(t, leIdx, 0, explainText)
			require.Greater(t, stdIdx, leIdx, "b <= 10 guard must stay before str_to_date( in scan Filter Cond:\n%s", explainText)

			// Reversed order: b >= 15 rejects b=5 before STR_TO_DATE -> exactly 1 warning 1411 ('not-a-date').
			vals, wireWarnings = queryStrings(t, "SELECT b FROM r4_range_order_t WHERE b >= 15 AND STR_TO_DATE(raw, '%Y-%m-%d') IS NULL AND b <= 30")
			require.Equal(t, []sql.NullString{{String: "20", Valid: true}}, vals)
			require.EqualValues(t, 1, wireWarnings)
			require.Equal(t, []mysqlWarningRow{
				{Level: "Warning", Code: 1411, Message: "Incorrect datetime value: 'not-a-date' for function str_to_date"},
			}, showWarnings(t))

			// Persisted single mixed block containing both b=5 and b=20: still exactly 1 warning 1411.
			execOK(t, "SELECT mo_ctl('dn', 'flush', '"+dbName+".r4_range_order_t')")
			vals, wireWarnings = queryStrings(t, "SELECT b FROM r4_range_order_t WHERE b <= 10 AND STR_TO_DATE(raw, '%Y-%m-%d') IS NULL AND b >= 1")
			require.Equal(t, []sql.NullString{{String: "5", Valid: true}}, vals)
			require.EqualValues(t, 1, wireWarnings)
			require.Equal(t, []mysqlWarningRow{
				{Level: "Warning", Code: 1411, Message: "Incorrect datetime value: '2024-02-31' for function str_to_date"},
			}, showWarnings(t))

			// Trailing 1292 analogue: b <= 10 rejects b=20 before STR_TO_DATE -> exactly 1 warning 1292.
			execOK(t, "CREATE TABLE r4_range_1292_t (a BIGINT, b BIGINT, raw VARCHAR(64), PRIMARY KEY(a, b))")
			execOK(t, "INSERT INTO r4_range_1292_t VALUES (1, 5, '2024-01-02xyz'), (1, 20, '2024-01-03abc')")
			vals, wireWarnings = queryStrings(t, "SELECT b FROM r4_range_1292_t WHERE b <= 10 AND STR_TO_DATE(raw, '%Y-%m-%d') IS NOT NULL AND b >= 1")
			require.Equal(t, []sql.NullString{{String: "5", Valid: true}}, vals)
			require.EqualValues(t, 1, wireWarnings)
			require.Equal(t, []mysqlWarningRow{
				{Level: "Warning", Code: 1292, Message: "Truncated incorrect date value: '2024-01-02xyz'"},
			}, showWarnings(t))
		})

		// 12. Nested diagnostic AND/OR still suppresses skipped-row warnings while diagnostic-free AND/OR preserves 3-valued results.
		t.Run("nested_and_or_and_diagnostic_free_control", func(t *testing.T) {
			execOK(t, "CREATE TABLE r5_nested_sc_t (id INT PRIMARY KEY, enabled BOOL, a BIGINT, raw VARCHAR(64))")
			execOK(t, "INSERT INTO r5_nested_sc_t VALUES (1, FALSE, 0, '2024-02-31'), (2, TRUE, 1, 'not-a-date'), (3, TRUE, 0, '2024-01-02xyz'), (4, NULL, 0, '2024-02-31'), (5, TRUE, NULL, '2024-02-31')")

			// Row 1 skipped by enabled=FALSE, row 2 skipped by a=1; rows 3..5 emit 1292, 1411, 1411.
			vals, wireWarnings := queryStrings(t, "SELECT enabled AND (a = 1 OR STR_TO_DATE(raw, '%Y-%m-%d') IS NULL) FROM r5_nested_sc_t ORDER BY id")
			require.Equal(t, []sql.NullString{
				{String: "0", Valid: true},
				{String: "1", Valid: true},
				{String: "0", Valid: true},
				{Valid: false},
				{String: "1", Valid: true},
			}, vals)
			require.EqualValues(t, 3, wireWarnings)
			require.Equal(t, []mysqlWarningRow{
				{Level: "Warning", Code: 1292, Message: "Truncated incorrect date value: '2024-01-02xyz'"},
				{Level: "Warning", Code: 1411, Message: "Incorrect datetime value: '2024-02-31' for function str_to_date"},
				{Level: "Warning", Code: 1411, Message: "Incorrect datetime value: '2024-02-31' for function str_to_date"},
			}, showWarnings(t))

			// Same nested predicate in WHERE: conjunct 1 (enabled) filters out FALSE (row 1) and NULL (row 4),
			// and inner OR short-circuits a=1 (row 2), leaving rows 3 (1292) and 5 (1411) -> 2 warnings.
			vals, wireWarnings = queryStrings(t, "SELECT id FROM r5_nested_sc_t WHERE enabled AND (a = 1 OR STR_TO_DATE(raw, '%Y-%m-%d') IS NULL) ORDER BY id")
			require.Equal(t, []sql.NullString{
				{String: "2", Valid: true},
				{String: "5", Valid: true},
			}, vals)
			require.EqualValues(t, 2, wireWarnings)
			require.Equal(t, []mysqlWarningRow{
				{Level: "Warning", Code: 1292, Message: "Truncated incorrect date value: '2024-01-02xyz'"},
				{Level: "Warning", Code: 1411, Message: "Incorrect datetime value: '2024-02-31' for function str_to_date"},
			}, showWarnings(t))

			// Diagnostic-free AND/OR direct-vector control with wide VARCHAR payloads and 3-valued NULLs.
			wide := strings.Repeat("a", 1024)
			execOK(t, "CREATE TABLE r5_plain_sc_t (id INT PRIMARY KEY, enabled BOOL, payload VARCHAR(2048))")
			execOK(t, "INSERT INTO r5_plain_sc_t VALUES (1, FALSE, '"+wide+"'), (2, NULL, '"+wide+"'), (3, TRUE, ''), (4, NULL, ''), (5, TRUE, '"+wide+"'), (6, FALSE, '')")

			vals, wireWarnings = queryStrings(t, "SELECT enabled AND LENGTH(payload) > 0 FROM r5_plain_sc_t ORDER BY id")
			require.Equal(t, []sql.NullString{
				{String: "0", Valid: true},
				{Valid: false},
				{String: "0", Valid: true},
				{String: "0", Valid: true},
				{String: "1", Valid: true},
				{String: "0", Valid: true},
			}, vals)
			require.EqualValues(t, 0, wireWarnings)
			require.Empty(t, showWarnings(t))

			vals, wireWarnings = queryStrings(t, "SELECT enabled OR LENGTH(payload) > 0 FROM r5_plain_sc_t ORDER BY id")
			require.Equal(t, []sql.NullString{
				{String: "1", Valid: true},
				{String: "1", Valid: true},
				{String: "1", Valid: true},
				{Valid: false},
				{String: "1", Valid: true},
				{String: "0", Valid: true},
			}, vals)
			require.EqualValues(t, 0, wireWarnings)
			require.Empty(t, showWarnings(t))
		})

		// 13. Sequence row-values (#33481/#34799) JOIN OR distributivity regression plus STR_TO_DATE ordering parity.
		t.Run("sequence_row_values_join_or_distributivity", func(t *testing.T) {
			execOK(t, "CREATE TABLE seq_src (k INT PRIMARY KEY)")
			execOK(t, "INSERT INTO seq_src VALUES (1),(2),(3)")
			execOK(t, "CREATE TABLE seq_dst (k INT PRIMARY KEY, n BIGINT)")
			execOK(t, "INSERT INTO seq_dst VALUES (1,1),(2,1),(3,2),(4,2),(5,4)")

			// Exact sequence_row_values.sql lines 65-73 (or_seq).
			execOK(t, "CREATE SEQUENCE or_seq START 1")
			vals, _ := queryStrings(t, "SELECT count(*) AS n FROM seq_src l JOIN seq_dst r ON l.k=r.k AND l.k=1 WHERE (CAST(nextval('or_seq') AS SIGNED)=2 OR CAST(nextval('or_seq') AS SIGNED)=2)")
			require.Equal(t, []sql.NullString{{String: "1", Valid: true}}, vals)
			vals, _ = queryStrings(t, "SELECT nextval('or_seq') AS v")
			require.Equal(t, []sql.NullString{{String: "3", Valid: true}}, vals)

			vals, _ = queryStrings(t, "SELECT count(*) AS n FROM seq_src l JOIN seq_dst r ON l.k=r.k AND l.k=1 AND (CAST(nextval('or_seq') AS SIGNED)=5 OR CAST(nextval('or_seq') AS SIGNED)=5)")
			require.Equal(t, []sql.NullString{{String: "1", Valid: true}}, vals)
			vals, _ = queryStrings(t, "SELECT nextval('or_seq') AS v")
			require.Equal(t, []sql.NullString{{String: "6", Valid: true}}, vals)

			vals, _ = queryStrings(t, "SELECT count(*) AS n FROM seq_src l JOIN seq_dst r ON (l.k=r.n AND CAST(nextval('or_seq') AS SIGNED)<0) OR (l.k=r.n AND CAST(nextval('or_seq') AS SIGNED)<0)")
			assert.Equal(t, []sql.NullString{{String: "0", Valid: true}}, vals)
			vals, _ = queryStrings(t, "SELECT nextval('or_seq') AS v")
			assert.Equal(t, []sql.NullString{{String: "15", Valid: true}}, vals)

			// Exact sequence_row_values.sql lines 76-78 (pair_seq).
			execOK(t, "CREATE SEQUENCE pair_seq START 1")
			vals, _ = queryStrings(t, "SELECT count(r.k) AS n FROM seq_src l LEFT JOIN seq_dst r ON l.k=r.n AND l.k+CAST(nextval('pair_seq') AS SIGNED)=r.n+1")
			assert.Equal(t, []sql.NullString{{String: "1", Valid: true}}, vals)
			vals, _ = queryStrings(t, "SELECT nextval('pair_seq') AS v")
			assert.Equal(t, []sql.NullString{{String: "5", Valid: true}}, vals)

			// Exact sequence_row_values.sql lines 81-85 (elim_seq).
			execOK(t, "CREATE SEQUENCE elim_seq START 1")
			vals, _ = queryStrings(t, "SELECT count(*) AS n FROM seq_src l LEFT JOIN seq_src r ON (l.k=r.k AND CAST(nextval('elim_seq') AS SIGNED)<0) OR (l.k=r.k AND CAST(nextval('elim_seq') AS SIGNED)<0)")
			assert.Equal(t, []sql.NullString{{String: "3", Valid: true}}, vals)
			vals, _ = queryStrings(t, "SELECT nextval('elim_seq') AS v")
			assert.Equal(t, []sql.NullString{{String: "7", Valid: true}}, vals)

			vals, _ = queryStrings(t, "SELECT count(*) AS n FROM seq_src l LEFT JOIN (SELECT k FROM seq_src WHERE CAST(nextval('elim_seq') AS SIGNED)<0) r ON l.k=r.k")
			assert.Equal(t, []sql.NullString{{String: "3", Valid: true}}, vals)
			vals, _ = queryStrings(t, "SELECT nextval('elim_seq') AS v")
			assert.Equal(t, []sql.NullString{{String: "11", Valid: true}}, vals)

			// STR_TO_DATE parity in JOIN OR predicates:
			// leading common key filters unmatched pairs without warnings, while
			// non-leading key after STR_TO_DATE is NOT hoisted ahead of diagnostics.
			execOK(t, "CREATE TABLE r7_diag_l (k INT PRIMARY KEY, raw VARCHAR(64))")
			execOK(t, "INSERT INTO r7_diag_l VALUES (1, '2024-02-31'), (2, 'bad-unmatched')")
			execOK(t, "CREATE TABLE r7_diag_r (k INT PRIMARY KEY, n INT, raw VARCHAR(64))")
			execOK(t, "INSERT INTO r7_diag_r VALUES (1, 1, '2024-01-02')")

			vals, wireWarnings := queryStrings(t, "SELECT count(*) FROM r7_diag_l l JOIN r7_diag_r r ON (l.k=r.n AND STR_TO_DATE(l.raw, '%Y-%m-%d') IS NULL) OR (l.k=r.n AND STR_TO_DATE(r.raw, '%Y-%m-%d') IS NULL)")
			require.Equal(t, []sql.NullString{{String: "1", Valid: true}}, vals)
			require.EqualValues(t, 1, wireWarnings)
			require.Equal(t, []mysqlWarningRow{
				{Level: "Warning", Code: 1411, Message: "Incorrect datetime value: '2024-02-31' for function str_to_date"},
			}, showWarnings(t))

			vals, wireWarnings = queryStrings(t, "SELECT count(*) FROM r7_diag_l l JOIN r7_diag_r r ON (STR_TO_DATE(l.raw, '%Y-%m-%d') IS NULL AND l.k=r.n) OR (r.k=99 AND l.k=r.n)")
			require.Equal(t, []sql.NullString{{String: "1", Valid: true}}, vals)
			require.EqualValues(t, 2, wireWarnings)
			require.Len(t, showWarnings(t), 2)

			// Reproduction A: UNKNOWN common condition inside IS NULL must NOT factor
			// diagnostic OR arms (both 1411 and 1292 must fire; likewise two 1411s).
			execOK(t, "CREATE TABLE r8_review_l (id INT PRIMARY KEY, k INT NOT NULL, raw VARCHAR(64))")
			execOK(t, "CREATE TABLE r8_review_r (id INT PRIMARY KEY, n INT NULL, raw VARCHAR(64))")
			execOK(t, "INSERT INTO r8_review_l VALUES (1, 1, '2024-02-31')")
			execOK(t, "INSERT INTO r8_review_r VALUES (1, NULL, '2024-01-02xyz')")

			vals, wireWarnings = queryStrings(t, "SELECT count(*) FROM r8_review_l l JOIN r8_review_r r ON l.id=r.id WHERE ((l.k=r.n AND STR_TO_DATE(l.raw, '%Y-%m-%d') IS NULL) OR (l.k=r.n AND STR_TO_DATE(r.raw, '%Y-%m-%d') IS NOT NULL)) IS NULL")
			assert.Equal(t, []sql.NullString{{String: "1", Valid: true}}, vals)
			assert.EqualValues(t, 2, wireWarnings)
			assert.Equal(t, []mysqlWarningRow{
				{Level: "Warning", Code: 1411, Message: "Incorrect datetime value: '2024-02-31' for function str_to_date"},
				{Level: "Warning", Code: 1292, Message: "Truncated incorrect date value: '2024-01-02xyz'"},
			}, showWarnings(t))

			// Nested 3-way diagnostic OR with UNKNOWN common condition: all 3 warnings fire.
			vals, wireWarnings = queryStrings(t, "SELECT count(*) FROM r8_review_l l JOIN r8_review_r r ON l.id=r.id WHERE (((l.k=r.n AND STR_TO_DATE(l.raw, '%Y-%m-%d') IS NULL) OR (l.k=r.n AND STR_TO_DATE(r.raw, '%Y-%m-%d') IS NOT NULL)) OR (l.k=r.n AND STR_TO_DATE('2024-02-30', '%Y-%m-%d') IS NULL)) IS NULL")
			assert.Equal(t, []sql.NullString{{String: "1", Valid: true}}, vals)
			assert.EqualValues(t, 3, wireWarnings)
			assert.Equal(t, []mysqlWarningRow{
				{Level: "Warning", Code: 1411, Message: "Incorrect datetime value: '2024-02-31' for function str_to_date"},
				{Level: "Warning", Code: 1292, Message: "Truncated incorrect date value: '2024-01-02xyz'"},
				{Level: "Warning", Code: 1411, Message: "Incorrect datetime value: '2024-02-30' for function str_to_date"},
			}, showWarnings(t))

			// Second-1411 variant of Reproduction A.
			execOK(t, "UPDATE r8_review_r SET raw='2024-02-30' WHERE id=1")
			vals, wireWarnings = queryStrings(t, "SELECT count(*) FROM r8_review_l l JOIN r8_review_r r ON l.id=r.id WHERE ((l.k=r.n AND STR_TO_DATE(l.raw, '%Y-%m-%d') IS NULL) OR (l.k=r.n AND STR_TO_DATE(r.raw, '%Y-%m-%d') IS NULL)) IS NULL")
			assert.Equal(t, []sql.NullString{{String: "1", Valid: true}}, vals)
			assert.EqualValues(t, 2, wireWarnings)
			assert.Equal(t, []mysqlWarningRow{
				{Level: "Warning", Code: 1411, Message: "Incorrect datetime value: '2024-02-31' for function str_to_date"},
				{Level: "Warning", Code: 1411, Message: "Incorrect datetime value: '2024-02-30' for function str_to_date"},
			}, showWarnings(t))

			// Reproduction B: mixed NEXTVAL + STR_TO_DATE with X=FALSE under IS NULL must
			// keep the sequence-only arm eager (nextval=2) while skipping STR_TO_DATE (0 warnings).
			execOK(t, "UPDATE r8_review_r SET n=2, raw='2024-01-02xyz' WHERE id=1")
			execOK(t, "CREATE SEQUENCE r8_review_seq START 1")
			vals, wireWarnings = queryStrings(t, "SELECT count(*) FROM r8_review_l l JOIN r8_review_r r ON l.id=r.id WHERE ((l.k=r.n AND CAST(nextval('r8_review_seq') AS SIGNED)>0) OR (l.k=r.n AND STR_TO_DATE(r.raw, '%Y-%m-%d') IS NOT NULL)) IS NULL")
			assert.Equal(t, []sql.NullString{{String: "0", Valid: true}}, vals)
			assert.EqualValues(t, 0, wireWarnings)
			assert.Empty(t, showWarnings(t))
			vals, _ = queryStrings(t, "SELECT nextval('r8_review_seq') AS v")
			assert.Equal(t, []sql.NullString{{String: "2", Valid: true}}, vals)

			// Nested 3-way mixed OR where outer arm carries STR_TO_DATE and inner arms carry NEXTVAL:
			// both eager sequence arms still advance (nextval=3) while STR_TO_DATE is skipped (0 warnings).
			execOK(t, "CREATE SEQUENCE r8_nested3_seq START 1")
			vals, wireWarnings = queryStrings(t, "SELECT count(*) FROM r8_review_l l JOIN r8_review_r r ON l.id=r.id WHERE (((l.k=r.n AND CAST(nextval('r8_nested3_seq') AS SIGNED)>0) OR (l.k=r.n AND CAST(nextval('r8_nested3_seq') AS SIGNED)>0)) OR (l.k=r.n AND STR_TO_DATE(r.raw, '%Y-%m-%d') IS NOT NULL)) IS NULL")
			assert.Equal(t, []sql.NullString{{String: "0", Valid: true}}, vals)
			assert.EqualValues(t, 0, wireWarnings)
			assert.Empty(t, showWarnings(t))
			vals, _ = queryStrings(t, "SELECT nextval('r8_nested3_seq') AS v")
			assert.Equal(t, []sql.NullString{{String: "3", Valid: true}}, vals)
		})
	})
}
