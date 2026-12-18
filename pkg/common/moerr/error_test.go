// Copyright 2021 - 2022 Matrix Origin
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
	"errors"
	"fmt"
	"io"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/util/errutil"
	"github.com/stretchr/testify/require"
)

func TestFormatDuplicateEntryMatchesErrorMessageWithoutReporting(t *testing.T) {
	previousReporter := errutil.GetReportErrorFunc()
	reports := 0
	errutil.SetErrorReporter(func(context.Context, error, int) {
		reports++
	})
	t.Cleanup(func() {
		errutil.SetErrorReporter(previousReporter)
	})

	for _, tc := range []struct {
		entry string
		key   string
	}{
		{entry: "1", key: "PRIMARY"},
		{entry: "", key: "unique_%"},
		{entry: "重复%值", key: "idx_name"},
	} {
		want := NewDuplicateEntry(NoReportContext(), tc.entry, tc.key).Error()
		require.Equal(t, want, FormatDuplicateEntry(tc.entry, tc.key))
	}
	require.Zero(t, reports)

	_ = NewDuplicateEntry(context.Background(), "1", "PRIMARY")
	require.Equal(t, 1, reports)
}

func pf1() {
	panic("foo")
}

func pf2(a, b int) int {
	return a / b
}

func pf3() {
	panic(NewInternalError(context.TODO(), fmt.Sprintf("%s %s %s %d", "foo", "bar", "zoo", 2)))
}

func PanicF(i int) (err *Error) {
	defer func() {
		if e := recover(); e != nil {
			err = ConvertPanicError(context.TODO(), e)
		}
	}()
	switch i {
	case 1:
		pf1()
	case 2:
		foo := pf2(1, 0)
		panic(foo)
	case 3:
		pf3()
	default:
		return nil
	}
	return
}

func TestPanicError(t *testing.T) {
	for i := 0; i <= 3; i++ {
		err := PanicF(i)
		if i == 0 {
			if err != nil {
				t.Errorf("No panic should be OK")
			}
		} else {
			if err == nil {
				t.Errorf("Uncaught panic")
			}
			if err.Succeeded() {
				t.Errorf("Caught OK panic")
			}
		}
	}
}

func TestNew_panic(t *testing.T) {
	defer func() {
		var err any
		if err = recover(); err != nil {
			require.Equal(t, "foobarzoo is not yet implemented", err.(*Error).Error())
			t.Logf("err: %+v", err)
		}
	}()
	panic(NewNYI(context.TODO(), "foobarzoo"))
}

func TestNew_MyErrorCode(t *testing.T) {
	err := NewDivByZero(context.TODO())
	require.Equal(t, ER_DIVISION_BY_ZERO, err.MySQLCode())

	err = NewQueryTimeout(context.TODO())
	require.Equal(t, ER_QUERY_TIMEOUT, err.MySQLCode())
	require.Equal(t, MySQLDefaultSqlState, err.SqlState())

	err = NewOutOfRange(context.TODO(), "int8", "1111")
	require.Equal(t, ER_DATA_OUT_OF_RANGE, err.MySQLCode())

	err = NewCannotConvertString(context.TODO(), "A\\xffB", "binary", "utf8mb4")
	require.Equal(t, ErrCannotConvertString, err.ErrorCode())
	require.Equal(t, ER_CANNOT_CONVERT_STRING, err.MySQLCode())
	require.Equal(t, MySQLDefaultSqlState, err.SqlState())
	require.Equal(t, "Cannot convert string 'A\\xffB' from binary to utf8mb4", err.Error())

	err = NewTooBigFieldLength(context.TODO(), "v", 16383)
	require.Equal(t, ErrTooBigFieldLength, err.ErrorCode())
	require.Equal(t, ER_TOO_BIG_FIELDLENGTH, err.MySQLCode())
	require.Equal(t, "42000", err.SqlState())
	require.Equal(t, "Column length too big for column 'v' (max = 16383); use BLOB or TEXT instead", err.Error())

	err = NewPreparedParamOutOfRange(context.TODO(), "unsigned integer", "EXECUTE")
	require.Equal(t, ErrPreparedParamOutOfRange, err.ErrorCode())
	require.Equal(t, ER_DATA_OUT_OF_RANGE, err.MySQLCode())
	require.Equal(t, "22003", err.SqlState())
	require.Equal(t, "unsigned integer value is out of range in 'EXECUTE'", err.Error())

	err = NewUnknownStmtHandler(context.TODO(), "stmt1", "DEALLOCATE PREPARE")
	require.Equal(t, ErrUnknownStmtHandler, err.ErrorCode())
	require.Equal(t, ER_UNKNOWN_STMT_HANDLER, err.MySQLCode())
	require.Equal(t, MySQLDefaultSqlState, err.SqlState())
	require.Equal(t,
		"Unknown prepared statement handler (stmt1) given to DEALLOCATE PREPARE",
		err.Error(),
	)

	err = NewNeedReprepare(context.TODO())
	require.Equal(t, ErrNeedReprepare, err.ErrorCode())
	require.Equal(t, ER_NEED_REPREPARE, err.MySQLCode())
	require.Equal(t, MySQLDefaultSqlState, err.SqlState())
	require.Equal(t, "Prepared statement needs to be re-prepared", err.Error())
}

func TestCollationErrorCodeContracts(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		err     *Error
		code    uint16
		mysql   uint16
		state   string
		message string
	}{
		{NewIllegalMixOfCollations(ctx, "utf8mb4_bin", "EXPLICIT", "utf8mb4_unicode_ci", "EXPLICIT", "="),
			20338, ER_CANT_AGGREGATE_2COLLATIONS, MySQLDefaultSqlState,
			"Illegal mix of collations (utf8mb4_bin,EXPLICIT) and (utf8mb4_unicode_ci,EXPLICIT) for operation '='"},
		{NewUnknownCollation(ctx, "no_such_collation"), 20339, ER_UNKNOWN_COLLATION, MySQLDefaultSqlState,
			"Unknown collation: 'no_such_collation'"},
		{NewCollationCharsetMismatch(ctx, "utf8mb4_general_ci", "binary"), 20341, ER_COLLATION_CHARSET_MISMATCH, "42000",
			"COLLATION 'utf8mb4_general_ci' is not valid for CHARACTER SET 'binary'"},
	} {
		t.Run(tc.message, func(t *testing.T) {
			require.Equal(t, tc.code, tc.err.ErrorCode())
			require.NotEqual(t, ErrInvalidJSONPathWildcard, tc.err.ErrorCode())
			require.Equal(t, tc.mysql, tc.err.MySQLCode())
			require.Equal(t, tc.state, tc.err.SqlState())
			require.Equal(t, tc.message, tc.err.Error())
			data, err := tc.err.MarshalBinary()
			require.NoError(t, err)
			decoded := new(Error)
			require.NoError(t, decoded.UnmarshalBinary(data))
			require.Equal(t, tc.err, decoded)
		})
	}
}

// TestFKRowIsReferencedMySQLError pins the client-visible wire pairing for
// parent-side FK rejections (issue #31453): MySQL 8.0 reports errno 1451
// (ER_ROW_IS_REFERENCED_2) with SQLSTATE 23000 for parent DELETE/UPDATE blocks.
func TestFKRowIsReferencedMySQLError(t *testing.T) {
	err := NewErrFKRowIsReferenced(context.Background())
	require.Equal(t, ErrFKRowIsReferenced, err.ErrorCode())
	require.Equal(t, ER_ROW_IS_REFERENCED_2, err.MySQLCode())
}

func TestWrongArgumentsMySQLError(t *testing.T) {
	err := NewWrongArguments(context.Background(), "nth_value")
	require.Equal(t, ErrWrongArguments, err.ErrorCode())
	require.Equal(t, ER_WRONG_ARGUMENTS, err.MySQLCode())
	require.Equal(t, MySQLDefaultSqlState, err.SqlState())
	require.Equal(t, "Incorrect arguments to nth_value", err.Error())
}

func TestSPRecursionLimitMySQLError(t *testing.T) {
	err := NewSPRecursionLimit(context.Background(), 1, "self_rec")
	require.Equal(t, ErrSPRecursionLimit, err.ErrorCode())
	require.Equal(t, uint16(1456), err.MySQLCode())
	require.Equal(t, "HY000", err.SqlState())
	require.Equal(t, "Recursive limit 1 (as set by the max_sp_recursion_depth variable) was exceeded for routine self_rec", err.Error())
}

func TestWindowInvalidUseMySQLError(t *testing.T) {
	err := NewWindowInvalidUse(context.Background(), "row_number")
	require.Equal(t, ErrWindowInvalidUse, err.ErrorCode())
	require.Equal(t, ER_WINDOW_INVALID_WINDOW_FUNC_USE, err.MySQLCode())
	require.Equal(t, MySQLDefaultSqlState, err.SqlState())
	require.Equal(t, "You cannot use the window function 'row_number' in this context", err.Error())
}

func TestInvalidGroupFuncUseMySQLError(t *testing.T) {
	err := NewInvalidGroupFuncUse(context.Background())
	require.Equal(t, ErrInvalidGroupFuncUse, err.ErrorCode())
	require.Equal(t, ER_INVALID_GROUP_FUNC_USE, err.MySQLCode())
	require.Equal(t, MySQLDefaultSqlState, err.SqlState())
	require.Equal(t, "Invalid use of group function", err.Error())
}

func TestNewInvalidJSONPathWildcard(t *testing.T) {
	err := NewInvalidJSONPathWildcard(context.Background())
	// The digest prerequisite reserves 20338 and 20339 on its own branch.
	require.Equal(t, uint16(20340), err.ErrorCode())
	require.Equal(t, ErrInvalidJSONPathWildcard, err.ErrorCode())
	require.Equal(t, ER_INVALID_JSON_PATH_WILDCARD, err.MySQLCode())
	require.Equal(t, "42000", err.SqlState())
	require.Equal(t,
		"In this situation, path expressions may not contain the * and ** tokens or an array range.",
		err.Error())

	data, marshalErr := err.MarshalBinary()
	require.NoError(t, marshalErr)
	decoded := new(Error)
	require.NoError(t, decoded.UnmarshalBinary(data))
	require.Equal(t, err, decoded)
}

func TestViewSelectTmpTableMySQLError(t *testing.T) {
	err := NewViewSelectTmpTable(context.Background(), "temp_for_view")
	require.Equal(t, ErrViewSelectTmpTable, err.ErrorCode())
	require.Equal(t, ER_VIEW_SELECT_TMPTABLE, err.MySQLCode())
	require.Equal(t, MySQLDefaultSqlState, err.SqlState())
	require.Equal(t, "View's SELECT refers to a temporary table 'temp_for_view'", err.Error())
}

func TestDeadLockDetectedMySQLError(t *testing.T) {
	for name, err := range map[string]*Error{
		"context":    NewDeadLockDetected(context.Background()),
		"no context": NewDeadLockDetectedNoCtx(),
	} {
		t.Run(name, func(t *testing.T) {
			check := func(err *Error) {
				t.Helper()
				require.Equal(t, ErrDeadLockDetected, err.ErrorCode())
				require.Equal(t, uint16(1213), err.MySQLCode())
				require.Equal(t, "40001", err.SqlState())
				require.Equal(t, "deadlock detected", err.Error())
				require.True(t, IsMoErrCode(err, ErrDeadLockDetected))
				require.True(t, MustRollbackTxn(err))
			}
			check(err)
			data, encodeErr := err.MarshalBinary()
			require.NoError(t, encodeErr)
			var decoded Error
			require.NoError(t, decoded.UnmarshalBinary(data))
			check(&decoded)
		})
	}
}

func TestLockWaitTimeoutMySQLError(t *testing.T) {
	err := NewLockWaitTimeout(context.Background())
	require.Equal(t, ErrLockWaitTimeout, err.ErrorCode())
	require.Equal(t, ER_LOCK_WAIT_TIMEOUT, err.MySQLCode())
	require.Equal(t, MySQLDefaultSqlState, err.SqlState())
	require.Equal(t, "Lock wait timeout exceeded; try restarting transaction", err.Error())

	noCtxErr := NewLockWaitTimeoutNoCtx()
	require.Equal(t, ErrLockWaitTimeout, noCtxErr.ErrorCode())
	require.Equal(t, ER_LOCK_WAIT_TIMEOUT, noCtxErr.MySQLCode())
}

func TestMaxPreparedStmtCountReachedMySQLError(t *testing.T) {
	err := NewMaxPreparedStmtCountReached(context.Background(), 2)
	require.Equal(t, ErrMaxPreparedStmtCountReached, err.ErrorCode())
	require.Equal(t, ER_MAX_PREPARED_STMT_COUNT_REACHED, err.MySQLCode())
	require.Equal(t, "42000", err.SqlState())
	require.Equal(t,
		"Can't create more than max_prepared_stmt_count statements (current value: 2)",
		err.Error())
}

func TestInvalidBitwiseOperandsSizeMySQLError(t *testing.T) {
	for _, err := range []*Error{
		NewInvalidBitwiseOperandsSize(context.Background()),
		NewInvalidBitwiseOperandsSizeNoCtx(),
	} {
		require.Equal(t, ErrInvalidBitwiseOperandsSize, err.ErrorCode())
		require.Equal(t, ER_INVALID_BITWISE_OPERANDS_SIZE, err.MySQLCode())
		require.Equal(t, "HY000", err.SqlState())
		require.Equal(t,
			"Binary operands of bitwise operators must be of equal length",
			err.Error())
	}
}

func TestJoinWithCleanup(t *testing.T) {
	primary := NewTxnNeedRetryNoCtx()
	cleanup := NewDeadLockDetectedNoCtx()
	require.NoError(t, JoinWithCleanup(nil, nil))
	require.Same(t, primary, JoinWithCleanup(primary, nil))
	require.Same(t, cleanup, JoinWithCleanup(nil, cleanup))
	both := JoinWithCleanup(primary, cleanup)
	require.ErrorIs(t, both, primary)
	require.ErrorIs(t, both, cleanup)
	require.True(t, MustRollbackTxn(both))
	require.True(t, IsMoErrCode(both, ErrTxnNeedRetry))
	require.False(t, IsMoErrCode(both, ErrDeadLockDetected))
	code, ok := GetMoErrCode(JoinWithCleanup(both, cleanup))
	require.True(t, ok)
	require.Equal(t, primary.ErrorCode(), code)
	require.False(t, IsMoErrCode(JoinWithCleanup(io.EOF, primary), ErrTxnNeedRetry))
}

func TestIsMoErrCode(t *testing.T) {
	err := NewDivByZero(context.TODO())
	require.True(t, IsMoErrCode(err, ErrDivByZero))
	require.False(t, IsMoErrCode(err, ErrOOM))

	err2 := NewInternalError(context.TODO(), "what is this")
	require.False(t, IsMoErrCode(err2, ErrDivByZero))
	require.False(t, IsMoErrCode(err2, ErrOOM))
}

func TestEncoding(t *testing.T) {
	e := NewDivByZero(context.TODO())
	data, err := e.MarshalBinary()
	require.Nil(t, err)
	e2 := new(Error)
	err = e2.UnmarshalBinary(data)
	require.Nil(t, err)
	require.Equal(t, e, e2)
}

func TestFencedTxnErrorEncoding(t *testing.T) {
	normal := NewLockTableBindChangedNoCtx()
	fenced := NewLockTableBindChangedForFencedTxnNoCtx()
	require.True(t, IsMoErrCode(fenced, ErrLockTableBindChanged))
	require.Equal(t, normal.Error(), fenced.Error())
	require.Equal(t, normal.MySQLCode(), fenced.MySQLCode())
	require.Equal(t, normal.SqlState(), fenced.SqlState())
	require.False(t, IsLockTableBindChangedForFencedTxn(normal))
	require.ErrorIs(t, fenced, normal)
	require.NotErrorIs(t, normal, fenced)
	joined := errors.Join(normal, fmt.Errorf("lock: %w", fenced))
	require.True(t, IsLockTableBindChangedForFencedTxn(joined))
	require.True(t, MustRollbackTxn(joined))
	require.True(t, IsLockTableBindChangedForFencedTxn(ConvertPanicError(t.Context(), fenced)))
	require.False(t, IsLockTableBindChangedForFencedTxn((*Error)(nil)))

	data, err := fenced.MarshalBinary()
	require.NoError(t, err)
	decoded := new(Error)
	require.NoError(t, decoded.UnmarshalBinary(data))
	require.True(t, IsLockTableBindChangedForFencedTxn(decoded))
	require.Equal(t, fenced, decoded)

	require.False(t, IsFencedTxnLockRejected(decoded))
	rejected := NewFencedTxnLockRejectedNoCtx()
	require.Equal(t, normal.Error(), rejected.Error())
	require.Equal(t, normal.MySQLCode(), rejected.MySQLCode())
	require.Equal(t, normal.SqlState(), rejected.SqlState())
	data, err = rejected.MarshalBinary()
	require.NoError(t, err)
	require.NoError(t, decoded.UnmarshalBinary(data))
	require.True(t, IsLockTableBindChangedForFencedTxn(decoded))
	require.True(t, IsFencedTxnLockRejected(decoded))

	// Decoding an older or ordinary error into a reused object clears the flag.
	data, err = normal.MarshalBinary()
	require.NoError(t, err)
	require.NoError(t, decoded.UnmarshalBinary(data))
	require.False(t, IsLockTableBindChangedForFencedTxn(decoded))
	require.Equal(t, normal, decoded)
}

func TestResourceExhaustedWithDetailsEncoding(t *testing.T) {
	err := NewResourceExhaustedf(context.Background(), "requested=%d used=%d limit=%d", 3, 5, 7)
	require.Equal(t, ErrOOM, err.ErrorCode())
	require.Equal(t, ER_ENGINE_OUT_OF_MEMORY, err.MySQLCode())
	require.Equal(t,
		"error: resource exhausted: requested=3 used=5 limit=7",
		err.Error())

	data, marshalErr := err.MarshalBinary()
	require.NoError(t, marshalErr)
	decoded := new(Error)
	require.NoError(t, decoded.UnmarshalBinary(data))
	require.Equal(t, err, decoded)
}

func TestNoSuchTableWithFormattedMessage(t *testing.T) {
	err := NewNoSuchTablef(context.Background(), "SQL parser error: table %q does not exist", "missing")
	require.Equal(t, ErrNoSuchTable, err.ErrorCode())
	require.Equal(t, ER_NO_SUCH_TABLE, err.MySQLCode())
	require.Equal(t, `SQL parser error: table "missing" does not exist`, err.Error())
}

func TestBadFieldErrorWithFormattedMessage(t *testing.T) {
	err := NewBadFieldErrorf(context.Background(), "invalid input: column %s does not exist", "metric")
	require.Equal(t, ErrBadFieldError, err.ErrorCode())
	require.Equal(t, ER_BAD_FIELD_ERROR, err.MySQLCode())
	require.Equal(t, "42S22", err.SqlState())
	require.Equal(t, "invalid input: column metric does not exist", err.Error())
}

func TestMPoolCapacityEncoding(t *testing.T) {
	err := NewMPoolCapacityNoCtxf("alloc %d bytes, cap %d", 8, 4)
	require.Equal(t, ErrMPoolCapacity, err.ErrorCode())
	require.Equal(t, ER_ENGINE_OUT_OF_MEMORY, err.MySQLCode())
	require.Contains(t, err.Error(), "alloc 8 bytes, cap 4")

	data, marshalErr := err.MarshalBinary()
	require.NoError(t, marshalErr)
	decoded := new(Error)
	require.NoError(t, decoded.UnmarshalBinary(data))
	require.Equal(t, err, decoded)
}

func TestErrSubqueryNo1RowContract(t *testing.T) {
	err := NewErrSubqueryNo1Row(context.Background())
	require.Equal(t, ErrSubqueryNo1Row, err.ErrorCode())
	require.Equal(t, ER_SUBQUERY_NO_1_ROW, err.MySQLCode())
	require.Equal(t, "21000", err.SqlState())
	require.Equal(t, "Subquery returns more than 1 row", err.Error())

	data, marshalErr := err.MarshalBinary()
	require.NoError(t, marshalErr)

	decoded := new(Error)
	require.NoError(t, decoded.UnmarshalBinary(data))
	require.Equal(t, err, decoded)
}

func TestErrTooManyRowsContract(t *testing.T) {
	err := NewTooManyRows(context.Background())
	require.Equal(t, ErrTooManyRows, err.ErrorCode())
	require.Equal(t, ER_TOO_MANY_ROWS, err.MySQLCode())
	require.Equal(t, "42000", err.SqlState())
	require.Equal(t, "Result consisted of more than one row", err.Error())

	data, marshalErr := err.MarshalBinary()
	require.NoError(t, marshalErr)

	decoded := new(Error)
	require.NoError(t, decoded.UnmarshalBinary(data))
	require.Equal(t, err, decoded)
}

func TestErrTooManyWindowsContract(t *testing.T) {
	err := NewErrTooManyWindows(context.Background(), 128, 127)
	require.Equal(t, ErrTooManyWindows, err.ErrorCode())
	require.Equal(t, ER_TOO_MANY_WINDOWS, err.MySQLCode())
	require.Equal(t, "HY000", err.SqlState())
	require.Equal(t, "Too many windows in SELECT: 128. Maximum allowed is 127. Use named windows to share windows between window functions.", err.Error())
}

func TestNamedWindowErrorContracts(t *testing.T) {
	ctx := context.Background()
	tests := []struct {
		name string
		err  *Error
		code uint16
	}{
		{"no such window", NewWindowNoSuchWindow(ctx, "missing"), ER_WINDOW_NO_SUCH_WINDOW},
		{"circularity", NewWindowCircularityInWindowGraph(ctx), ER_WINDOW_CIRCULARITY_IN_WINDOW_GRAPH},
		{"child partitioning", NewWindowNoChildPartitioning(ctx), ER_WINDOW_NO_CHILD_PARTITIONING},
		{"inherit frame", NewWindowNoInheritFrame(ctx, "base"), ER_WINDOW_NO_INHERIT_FRAME},
		{"redefine order by", NewWindowNoRedefineOrderBy(ctx, "child", "base"), ER_WINDOW_NO_REDEFINE_ORDER_BY},
		{"duplicate name", NewWindowDuplicateName(ctx, "w"), ER_WINDOW_DUPLICATE_NAME},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			require.Equal(t, test.code, test.err.MySQLCode())
			require.Equal(t, MySQLDefaultSqlState, test.err.SqlState())
		})
	}
}

func TestErrCantChangeTxnCodeRemainsStable(t *testing.T) {
	// This code is part of the client-visible compatibility contract. New
	// MatrixOne errors must use a fresh code instead of renumbering it.
	require.Equal(t, uint16(20325), ErrCantChangeTxn)
}

func TestErrWrongNumberOfColumnsInSelectContract(t *testing.T) {
	err := NewWrongNumberOfColumnsInSelect(context.Background())
	require.Equal(t, ErrWrongNumberOfColumnsInSelect, err.ErrorCode())
	require.Equal(t, ER_WRONG_NUMBER_OF_COLUMNS_IN_SELECT, err.MySQLCode())
	require.Equal(t, "21000", err.SqlState())
	require.Equal(t, "The used SELECT statements have a different number of columns", err.Error())

	data, marshalErr := err.MarshalBinary()
	require.NoError(t, marshalErr)

	decoded := new(Error)
	require.NoError(t, decoded.UnmarshalBinary(data))
	require.Equal(t, err, decoded)
}

func TestTooLongIdentMySQLError(t *testing.T) {
	err := NewTooLongIdent(context.Background(), "identifier")
	require.Equal(t, ErrTooLongIdent, err.ErrorCode())
	require.Equal(t, ER_TOO_LONG_IDENT, err.MySQLCode())
	require.Equal(t, "42000", err.SqlState())
	require.Equal(t, "Identifier name 'identifier' is too long", err.Error())
}

func TestUserLockWrongNameMySQLError(t *testing.T) {
	err := NewUserLockWrongName(context.Background(), "NULL")
	require.Equal(t, ErrUserLockWrongName, err.ErrorCode())
	require.Equal(t, uint16(ER_USER_LOCK_WRONG_NAME), err.MySQLCode())
	require.Equal(t, "42000", err.SqlState())
	require.Equal(t, "Incorrect user-level lock name 'NULL'.", err.Error())

	data, marshalErr := err.MarshalBinary()
	require.NoError(t, marshalErr)
	decoded := new(Error)
	require.NoError(t, decoded.UnmarshalBinary(data))
	require.Equal(t, err, decoded)
}

type fakeErr struct {
}

func (f *fakeErr) Error() string {
	return "fake error"
}

func TestIsSameMoErr(t *testing.T) {
	var a, b error
	require.False(t, IsSameMoErr(a, b))

	_, ok := GetMoErrCode(a)
	require.False(t, ok)

	_, ok = GetMoErrCode(b)
	require.False(t, ok)

	a = &fakeErr{}
	require.False(t, IsSameMoErr(a, b))

	_, ok = GetMoErrCode(a)
	require.False(t, ok)

	b = &fakeErr{}
	require.False(t, IsSameMoErr(a, b))

	_, ok = GetMoErrCode(b)
	require.False(t, ok)

	a = GetOkExpectedEOB()
	require.False(t, IsSameMoErr(a, b))

	code, ok := GetMoErrCode(a)
	require.True(t, ok)
	require.Equal(t, OkExpectedEOB, code)

	b = GetOkExpectedDup()
	require.False(t, IsSameMoErr(a, b))

	code, ok = GetMoErrCode(b)
	require.True(t, ok)
	require.Equal(t, OkExpectedDup, code)

	b = nil
	require.False(t, IsSameMoErr(a, b))

	b = GetOkExpectedEOB()
	require.True(t, IsSameMoErr(a, b))
}

// TestNewErrTooBigPrecision tests the NewErrTooBigPrecision error constructor
func TestNewErrTooBigPrecision(t *testing.T) {
	ctx := context.TODO()

	// Test with function name "now"
	err := NewErrTooBigPrecision(ctx, 7, "now", 6)
	require.NotNil(t, err)
	require.Equal(t, ErrTooBigPrecision, err.ErrorCode())
	require.Equal(t, ER_TOO_BIG_PRECISION, err.MySQLCode())
	require.Contains(t, err.Error(), "Too-big precision 7 specified for 'now'")
	require.Contains(t, err.Error(), "Maximum is 6")

	// Test with function name "sysdate"
	err = NewErrTooBigPrecision(ctx, -1, "sysdate", 6)
	require.NotNil(t, err)
	require.Equal(t, ErrTooBigPrecision, err.ErrorCode())
	require.Contains(t, err.Error(), "Too-big precision -1 specified for 'sysdate'")
	require.Contains(t, err.Error(), "Maximum is 6")

	// Test with type name "TIMESTAMP"
	err = NewErrTooBigPrecision(ctx, 10, "TIMESTAMP", 6)
	require.NotNil(t, err)
	require.Equal(t, ErrTooBigPrecision, err.ErrorCode())
	require.Contains(t, err.Error(), "Too-big precision 10 specified for 'TIMESTAMP'")
	require.Contains(t, err.Error(), "Maximum is 6")

	// Verify error code
	code, ok := GetMoErrCode(err)
	require.True(t, ok)
	require.Equal(t, ErrTooBigPrecision, code)
}

func Test_ForCoverage(t *testing.T) {
	ctx := context.Background()
	cut := NewGroupConcatCut(ctx, "Row 2 was cut by GROUP_CONCAT()")
	require.True(t, IsMoErrCode(cut, ErrGroupConcatCut))
	require.Equal(t, ER_CUT_VALUE_GROUP_CONCAT, cut.MySQLCode())
	require.Equal(t, "Row 2 was cut by GROUP_CONCAT()", cut.Error())

	err := NewDataTruncatedf(ctx, "test", "test")
	require.True(t, IsMoErrCode(err, ErrDataTruncated))

	err = NewConstraintViolationf(ctx, "test")
	require.True(t, IsMoErrCode(err, ErrConstraintViolation))

	err = NewTxnWriteConflictf(ctx, "test")
	require.True(t, IsMoErrCode(err, ErrTxnWriteConflict))

	err = NewTxnErrorf(ctx, "test")
	require.True(t, IsMoErrCode(err, ErrTxnError))

	err = NewTAEErrorf(ctx, "test")
	require.True(t, IsMoErrCode(err, ErrTAEError))

	err = NewDragonboatTimeoutf(ctx, "test")
	require.True(t, IsMoErrCode(err, ErrDragonboatTimeout))

	err = NewDragonboatTimeoutTooSmallf(ctx, "test")
	require.True(t, IsMoErrCode(err, ErrDragonboatTimeoutTooSmall))

	err = NewDragonboatInvalidDeadlinef(ctx, "test")
	require.True(t, IsMoErrCode(err, ErrDragonboatInvalidDeadline))

	err = NewDragonboatRejectedf(ctx, "test")
	require.True(t, IsMoErrCode(err, ErrDragonboatRejected))

	err = NewDragonboatInvalidPayloadSizef(ctx, "test")
	require.True(t, IsMoErrCode(err, ErrDragonboatInvalidPayloadSize))

	err = NewDragonboatShardNotReadyf(ctx, "test")
	require.True(t, IsMoErrCode(err, ErrDragonboatShardNotReady))

	err = NewDragonboatSystemClosedf(ctx, "test")
	require.True(t, IsMoErrCode(err, ErrDragonboatSystemClosed))

	err = NewDragonboatInvalidRangef(ctx, "test")
	require.True(t, IsMoErrCode(err, ErrDragonboatInvalidRange))

	err = NewDragonboatShardNotFoundf(ctx, "test")
	require.True(t, IsMoErrCode(err, ErrDragonboatShardNotFound))

	err = NewDragonboatOtherSystemErrorf(ctx, "test")
	require.True(t, IsMoErrCode(err, ErrDragonboatOtherSystemError))

	err = NewTAECommitf(ctx, "test")
	require.True(t, IsMoErrCode(err, ErrTAECommit))

	err = NewTAERollbackf(ctx, "test")
	require.True(t, IsMoErrCode(err, ErrTAERollback))

	err = NewTAEPreparef(ctx, "test")
	require.True(t, IsMoErrCode(err, ErrTAEPrepare))

	err = NewTxnStaleNoCtxf("test")
	require.True(t, IsMoErrCode(err, ErrTxnStale))
}

// TestNewErrCastWidthExceeded verifies the cast width-violation error carries the
// ErrCastWidthExceeded code and maps to MySQL ER_DATA_TOO_LONG (1406) — the
// correct protocol code for an over-length write. The message template is bare
// "%s" (no "internal error:" prefix); the JDBC driver then wraps it as
// java.sql.DataTruncation, which the BVT result files reflect.
func TestNewErrCastWidthExceeded(t *testing.T) {
	ctx := context.Background()
	err := NewErrCastWidthExceeded(ctx, "Can't cast 'abcd' to VARCHAR type. Src length 4 is larger than Dest length 3")

	require.Equal(t, ErrCastWidthExceeded, err.ErrorCode())
	require.Equal(t, uint16(ER_DATA_TOO_LONG), err.MySQLCode())
	require.Equal(t, "22001", err.SqlState())
	require.True(t, IsMoErrCode(err, ErrCastWidthExceeded))
	// Bare "%s" template: the diagnostic message is carried verbatim.
	require.Equal(t,
		"Can't cast 'abcd' to VARCHAR type. Src length 4 is larger than Dest length 3",
		err.Error())
}

// ConvertGoError keeps a cancellation or deadline recognisable: errors.Is still
// matches the context sentinel, also after an RPC round trip, while the result
// stays a *moerr.Error for the RPC encoders.
func TestConvertGoErrorKeepsContextIdentity(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		cause, other error
		code         uint16
		mysqlCode    uint16
	}{
		{context.Canceled, context.DeadlineExceeded, ErrContextCanceled, ER_QUERY_INTERRUPTED},
		{context.DeadlineExceeded, context.Canceled, ErrDeadlineExceeded, ER_UNKNOWN_ERROR},
	} {
		for _, in := range []error{
			tc.cause,
			fmt.Errorf("reading magic footer of parquet file: %w (read: 0)", tc.cause),
		} {
			got := ConvertGoError(ctx, in)
			me, ok := got.(*Error)
			require.True(t, ok, "RPC encoders type-assert *moerr.Error")
			require.Equal(t, tc.code, me.ErrorCode())
			require.Equal(t, tc.mysqlCode, me.MySQLCode())
			require.Equal(t, in.Error(), me.Error(), "the original text is kept")
			require.ErrorIs(t, got, tc.cause)
			require.NotErrorIs(t, got, tc.other)

			// RPC serializes the code: identity survives the round trip.
			data, err := me.MarshalBinary()
			require.NoError(t, err)
			var decoded Error
			require.NoError(t, decoded.UnmarshalBinary(data))
			require.ErrorIs(t, &decoded, tc.cause)
		}
	}

	// A deadline joined with a cancellation is not hidden by it.
	joined := errors.Join(context.Canceled, context.DeadlineExceeded)
	require.True(t, IsMoErrCode(ConvertGoError(ctx, joined), ErrDeadlineExceeded))

	// Only errors converted from context errors match: a killed query or a
	// statement timeout built directly keeps its existing errors.Is behaviour.
	require.NotErrorIs(t, NewQueryInterrupted(ctx), context.Canceled)
	require.NotErrorIs(t, NewQueryTimeout(ctx), context.DeadlineExceeded)
	require.NotErrorIs(t, NewInternalErrorNoCtx("context canceled"), context.Canceled)
	// Identity comparison of moerr values is unchanged.
	qi := NewQueryInterrupted(ctx)
	require.ErrorIs(t, qi, qi)

	// Other errors convert as before.
	plain := ConvertGoError(ctx, fmt.Errorf("disk on fire"))
	require.True(t, IsMoErrCode(plain, ErrInternal))
	require.True(t, IsMoErrCode(ConvertGoError(ctx, io.EOF), ErrUnexpectedEOF))
	require.Nil(t, ConvertGoError(ctx, nil))
}

func TestChangeWatchErrorIdentity(t *testing.T) {
	for _, tt := range []struct {
		name      string
		err       *Error
		code      uint16
		mysqlCode uint16
		sqlState  string
	}{
		{"stale snapshot", NewSnapshotNotAfter(t.Context()), ErrSnapshotNotAfter, ErrSnapshotNotAfter, "40001"},
		{"history unavailable", NewChangeWatchHistoryUnavailable(t.Context(), "retention gap"), ErrChangeWatchHistoryUnavailable, 22602, "HY000"},
		{"retry same marker", NewChangeWatchRetry(t.Context(), "busy"), ErrChangeWatchRetry, 22603, "HY000"},
		{"capacity exceeded", NewChangeWatchCapacity(t.Context(), "work limit"), ErrChangeWatchCapacity, 22604, "HY000"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.code, tt.err.ErrorCode())
			require.Equal(t, tt.mysqlCode, tt.err.MySQLCode())
			require.Equal(t, tt.sqlState, tt.err.SqlState())

			encoded, err := tt.err.MarshalBinary()
			require.NoError(t, err)
			var decoded Error
			require.NoError(t, decoded.UnmarshalBinary(encoded))
			require.Equal(t, tt.code, decoded.ErrorCode())
			require.Equal(t, tt.mysqlCode, decoded.MySQLCode())
			require.Equal(t, tt.sqlState, decoded.SqlState())
		})
	}
}

type panicSentinel struct{ inner error }

func (e panicSentinel) Error() string { return "sentinel: " + e.inner.Error() }
func (e panicSentinel) Unwrap() error { return e.inner }

func TestConvertPanic(t *testing.T) {
	recovered := func(f func()) (err error) {
		defer func() {
			err = ConvertPanic(context.TODO(), recover())
		}()
		f()
		return nil
	}

	// A panicked error keeps its identity, also when it wraps a *Error.
	cause := panicSentinel{inner: NewInternalErrorNoCtx("admission rejected")}
	err := recovered(func() { panic(cause) })
	require.Equal(t, error(cause), err)

	// A runtime fault is an internal panic error.
	err = recovered(func() { _ = pf2(1, 0) })
	require.True(t, IsMoErrCode(err, ErrInternal))
	require.Contains(t, err.Error(), "panic")

	// A *Error keeps its code.
	err = recovered(pf3)
	require.True(t, IsMoErrCode(err, ErrInternal))
	require.Contains(t, err.Error(), "foo bar zoo 2")

	// Any other value is an internal panic error.
	err = recovered(pf1)
	require.True(t, IsMoErrCode(err, ErrInternal))
	require.Contains(t, err.Error(), "panic foo")
}
