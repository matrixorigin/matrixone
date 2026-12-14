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

package moerr

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestSqlStateMatchesMySQL: an error that reports a MySQL error number must
// report the SQLSTATE MySQL pairs with that number. Clients route on SQLSTATE
// -- JDBC picks the SQLException subclass from its class, so an integrity
// violation sent as HY000 does not surface as
// SQLIntegrityConstraintViolationException -- and MO already carries MySQL's
// own table in mysql_error_define.go, so the two must not drift.
//
// HY000 stays correct wherever MySQL itself uses it, and for a code MySQL does
// not define.
func TestSqlStateMatchesMySQL(t *testing.T) {
	for code, item := range errorMsgRefer {
		mysqlRef, ok := MysqlErrorMsgRefer[item.mysqlCode]
		if !ok {
			continue // not a MySQL error number: HY000 is the right default
		}
		if len(mysqlRef.SqlStates) == 0 {
			continue
		}
		want := mysqlRef.SqlStates[0]
		// Warning-class SQLSTATEs need per-error checks: strict ENUM/SET
		// truncation is a real ERR packet with 01000, while legacy warnings
		// retain their existing mappings. See the dedicated truncation test.
		if strings.HasPrefix(want, "01") {
			continue
		}
		require.NotEmpty(t, item.sqlStates, "error %d has no SQLSTATE", code)
		require.Equal(t, want, item.sqlStates[0],
			"error code %d (MySQL %d): SQLSTATE %q, but MySQL uses %q",
			code, item.mysqlCode, item.sqlStates[0], want)
	}
}

// TestDuplicateEntrySqlState pins the case that motivated the sweep: a
// duplicate key is an integrity constraint violation (SQLSTATE class 23), not
// a general error.
func TestDuplicateEntrySqlState(t *testing.T) {
	err := NewDuplicateEntryNoCtx("1", "a")
	require.Equal(t, ER_DUP_ENTRY, err.MySQLCode())
	require.Equal(t, "23000", err.SqlState())
}

func TestUnsupportedPSSqlState(t *testing.T) {
	err := NewUnsupportedPS(t.Context())
	require.Equal(t, ErrUnsupportedPS, err.ErrorCode())
	require.Equal(t, uint16(1295), err.MySQLCode())
	require.Equal(t, "HY000", err.SqlState())
	require.Equal(t, MysqlErrorMsgRefer[ER_UNSUPPORTED_PS].ErrorMsgOrFormat, err.Error())
}

// TestIsRealError pins moerr's code taxonomy: Ok signals, Info and Warning
// codes are carried by the same type as failures but are not failures. Callers
// that act on an error -- aborting a transaction, for one -- must be able to
// tell them apart, so the boundary is asserted here rather than inferred.
func TestIsRealError(t *testing.T) {
	notErrors := map[string]uint16{
		"ok":                Ok,
		"ok stop recur":     OkStopCurrRecur,
		"ok expected eof":   OkExpectedEOF,
		"mysql client quit": MysqlClientQuit,
		"ok max":            OkMax,
		"info":              ErrInfo,
		"load info":         ErrLoadInfo,
		"warning":           ErrWarn,
		"data truncated":    ErrWarnDataTruncated,
	}
	for name, code := range notErrors {
		require.False(t, (&Error{code: code}).IsRealError(), "%s (%d) is not a failure", name, code)
	}

	realErrors := map[string]uint16{
		"start of the error range": ErrStart,
		"internal":                 ErrInternal,
		"duplicate entry":          ErrDuplicateEntry,
		"deadlock":                 ErrDeadLockDetected,
	}
	for name, code := range realErrors {
		require.True(t, (&Error{code: code}).IsRealError(), "%s (%d) is a failure", name, code)
	}

	// every code the package defines is on one side or the other, and the
	// boundary is exactly ErrStart
	require.False(t, (&Error{code: ErrStart - 1}).IsRealError())
	require.True(t, (&Error{code: ErrStart}).IsRealError())
}

func TestEnumSetValueTruncatedIsRealError(t *testing.T) {
	for _, constructor := range []func(context.Context, string) *Error{NewEnumSetValueTruncated, NewAssignmentValueTruncated} {
		err := constructor(context.Background(), "Data truncated for DOUBLE value: 'inf'")
		require.Equal(t, uint16(20210), err.ErrorCode())
		require.Equal(t, uint16(WARN_DATA_TRUNCATED), err.MySQLCode())
		require.Equal(t, "01000", err.SqlState())
		require.True(t, err.IsRealError())
		data, encodeErr := err.MarshalBinary()
		require.NoError(t, encodeErr)
		var decoded Error
		require.NoError(t, decoded.UnmarshalBinary(data))
		require.Equal(t, err.ErrorCode(), decoded.ErrorCode())
		require.Equal(t, err.MySQLCode(), decoded.MySQLCode())
		require.Equal(t, err.SqlState(), decoded.SqlState())
		require.Equal(t, err.Error(), decoded.Error())
		require.True(t, decoded.IsRealError())
	}
}
