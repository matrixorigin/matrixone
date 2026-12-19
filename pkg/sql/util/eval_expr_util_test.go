// Copyright 2021 Matrix Origin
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

package util

import (
	"github.com/matrixorigin/matrixone/pkg/common/moerr"

	"errors"
	"math"
	"strconv"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestHexToInt(t *testing.T) {
	var val uint64
	var err error

	val, err = HexToInt("0x1")
	require.NoError(t, err)
	require.Equal(t, uint64(1), val)

	val, err = HexToInt("0x123456789abcdef")
	require.NoError(t, err)
	require.Equal(t, uint64(81985529216486895), val)

	_, err = HexToInt("0xg")
	require.Error(t, err)
}

func TestSetInsertValueStringBinaryHexPadding(t *testing.T) {
	proc := testutil.NewProcess(t)

	testCases := []struct {
		name        string
		literal     string
		typ         types.Type
		expected    []byte
		expectError bool
	}{
		{
			name:     "binary pads to declared width",
			literal:  "0x4142",
			typ:      types.New(types.T_binary, 4, 0),
			expected: []byte{0x41, 0x42, 0x00, 0x00},
		},
		{
			name:     "varbinary keeps decoded width",
			literal:  "0x4142",
			typ:      types.New(types.T_varbinary, 4, 0),
			expected: []byte{0x41, 0x42},
		},
		{
			name:        "binary rejects decoded value over declared width",
			literal:     "0x4142",
			typ:         types.New(types.T_binary, 1, 0),
			expectError: true,
		},
		{
			name:        "varbinary rejects decoded value over declared width",
			literal:     "0x4142",
			typ:         types.New(types.T_varbinary, 1, 0),
			expectError: true,
		},
		{
			name:        "varbinary counts decoded bytes instead of runes",
			literal:     "0xC3A9",
			typ:         types.New(types.T_varbinary, 1, 0),
			expectError: true,
		},
		{
			name:     "binary accepts odd digit hex literal",
			literal:  "0x1",
			typ:      types.New(types.T_binary, 2, 0),
			expected: []byte{0x01, 0x00},
		},
		{
			name:        "invalid hex is rejected",
			literal:     "0xgg",
			typ:         types.New(types.T_binary, 4, 0),
			expectError: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			numVal := tree.NewNumVal(tc.literal, tc.literal, false, tree.P_hexnum)
			canInsert, got, err := SetInsertValueString(proc, numVal, &tc.typ)
			if tc.expectError {
				require.Error(t, err)
				require.False(t, canInsert)
				return
			}
			require.NoError(t, err)
			require.True(t, canInsert)
			require.Equal(t, tc.expected, got)
		})
	}
}

func TestSetInsertValueStringBinaryStringKeepsLegacyWidthBehavior(t *testing.T) {
	proc := testutil.NewProcess(t)
	typ := types.New(types.T_binary, 2, 0)
	numVal := tree.NewNumVal("时", "时", false, tree.P_char)

	canInsert, got, err := SetInsertValueString(proc, numVal, &typ)
	require.NoError(t, err)
	require.True(t, canInsert)
	require.Equal(t, []byte("时"), got)
}

func TestBinaryToInt(t *testing.T) {
	var val uint64
	var err error

	val, err = BinaryToInt("0x1")
	require.NoError(t, err)
	require.Equal(t, uint64(1), val)

	val, err = BinaryToInt("0b0101010101001")
	require.NoError(t, err)
	require.Equal(t, uint64(2729), val)

	_, err = BinaryToInt("0x2")
	require.Error(t, err)
}

// Issue #34559 (backport of #30367/#30639): integer-family VALUES literals
// used to be scaled into the DECIMAL carrier without a width check, so
// VALUES (1101) was stored into DECIMAL(1,0) while '1102' was rejected.
func TestIntLiteralIntoColumnKeepsDecimalWidth(t *testing.T) {
	proc := testutil.NewProcess(t)
	dec10 := types.New(types.T_decimal64, 1, 0)
	dec182 := types.New(types.T_decimal64, 18, 2)
	dec180 := types.New(types.T_decimal64, 18, 0)
	dec382 := types.New(types.T_decimal128, 38, 2)
	dec55 := types.New(types.T_decimal128, 5, 5)
	intVal := func(v int64) *tree.NumVal {
		abs := v
		if v < 0 {
			abs = -v
		}
		return tree.NewNumVal(v, strconv.FormatInt(abs, 10), v < 0, tree.P_int64)
	}
	uintVal := func(v uint64) *tree.NumVal {
		return tree.NewNumVal(v, strconv.FormatUint(v, 10), false, tree.P_uint64)
	}

	t.Run("decimal64 integer family literals reject out-of-range values", func(t *testing.T) {
		for _, nv := range []*tree.NumVal{
			intVal(1101), intVal(-1102), intVal(10), intVal(-10),
			uintVal(1101), uintVal(math.MaxUint64),
			tree.NewNumVal("0x44D", "0x44D", false, tree.P_hexnum),
			tree.NewNumVal("0b1010", "0b1010", false, tree.P_bit),
		} {
			_, _, err := SetInsertValueDecimal64(proc, nv, &dec10)
			require.Error(t, err, nv.String())
			require.Contains(t, err.Error(), "beyond the range, can't be converted to Decimal64(1,0).")
		}
		// Same contract as the string path that already rejected '1102'.
		_, _, err := SetInsertValueDecimal64(proc, tree.NewNumVal("1102", "1102", false, tree.P_char), &dec10)
		require.Error(t, err)
		require.Contains(t, err.Error(), "beyond the range, can't be converted to Decimal64(1,0).")
	})

	t.Run("decimal64 signed scale overflow", func(t *testing.T) {
		for _, tc := range []struct {
			width, scale int32
			values       []*tree.NumVal
		}{
			{16, 16, []*tree.NumVal{
				intVal(1844), intVal(-1844), uintVal(1844),
				tree.NewNumVal("0x734", "0x734", false, tree.P_hexnum),
				tree.NewNumVal("0b11100110100", "0b11100110100", false, tree.P_bit),
				tree.NewNumVal("1844", "1844", false, tree.P_char),
			}},
			{16, 2, []*tree.NumVal{intVal(184467440737095516), intVal(-184467440737095516), uintVal(184467440737095516)}},
			{18, 2, []*tree.NumVal{intVal(184467440737095516)}},
			{18, 1, []*tree.NumVal{intVal(1844674407370955161), intVal(-1844674407370955161), uintVal(1844674407370955161)}},
		} {
			typ := types.New(types.T_decimal64, tc.width, tc.scale)
			for _, value := range tc.values {
				_, got, err := SetInsertValueDecimal64(proc, value, &typ)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "%s DECIMAL(%d,%d) yielded %s: %v",
					value.String(), tc.width, tc.scale, got.Format(tc.scale), err)
			}
		}

		for _, tc := range []struct {
			width, scale int32
			value        *tree.NumVal
			want         string
		}{
			{16, 16, uintVal(0), "0.0000000000000000"},
			{16, 2, intVal(99999999999999), "99999999999999.00"},
			{16, 2, tree.NewNumVal("0x734", "0x734", false, tree.P_hexnum), "1844.00"},
			{16, 2, tree.NewNumVal("0b11100110100", "0b11100110100", false, tree.P_bit), "1844.00"},
			{18, 1, intVal(-99999999999999999), "-99999999999999999.0"},
		} {
			typ := types.New(types.T_decimal64, tc.width, tc.scale)
			canInsert, got, err := SetInsertValueDecimal64(proc, tc.value, &typ)
			require.NoError(t, err)
			require.True(t, canInsert)
			require.Equal(t, tc.want, got.Format(tc.scale))
		}
	})

	t.Run("decimal64 boundaries are accepted", func(t *testing.T) {
		for v, want := range map[int64]string{-9: "-9", 0: "0", 9: "9"} {
			canInsert, got, err := SetInsertValueDecimal64(proc, intVal(v), &dec10)
			require.NoError(t, err)
			require.True(t, canInsert)
			require.Equal(t, want, got.Format(0))
		}
		canInsert, got, err := SetInsertValueDecimal64(proc, intVal(9999999999999999), &dec182)
		require.NoError(t, err)
		require.True(t, canInsert)
		require.Equal(t, "9999999999999999.00", got.Format(2))
		_, _, err = SetInsertValueDecimal64(proc, intVal(10000000000000000), &dec182)
		require.Error(t, err)

		canInsert, got, err = SetInsertValueDecimal64(proc, intVal(999999999999999999), &dec180)
		require.NoError(t, err)
		require.True(t, canInsert)
		require.Equal(t, "999999999999999999", got.Format(0))
		_, _, err = SetInsertValueDecimal64(proc, intVal(math.MaxInt64), &dec180)
		require.Error(t, err)
		// MaxUint64 must not wrap negative inside DECIMAL64.
		_, _, err = SetInsertValueDecimal64(proc, uintVal(math.MaxUint64), &dec180)
		require.Error(t, err)
	})

	t.Run("decimal128 integer literals keep width and sign", func(t *testing.T) {
		canInsert, got, err := SetInsertValueDecimal128(proc, uintVal(math.MaxUint64), &dec382)
		require.NoError(t, err)
		require.True(t, canInsert)
		require.Equal(t, "18446744073709551615.00", got.Format(2))
		canInsert, got, err = SetInsertValueDecimal128(proc, intVal(-5), &dec382)
		require.NoError(t, err)
		require.True(t, canInsert)
		require.Equal(t, "-5.00", got.Format(2))

		_, _, err = SetInsertValueDecimal128(proc, intVal(1), &dec55)
		require.Error(t, err)
		require.Contains(t, err.Error(), "beyond the range, can't be converted to Decimal128(5,5).")
		_, _, err = SetInsertValueDecimal128(proc, uintVal(math.MaxUint64), &dec55)
		require.Error(t, err)
		canInsert, got, err = SetInsertValueDecimal128(proc, intVal(0), &dec55)
		require.NoError(t, err)
		require.True(t, canInsert)
		require.Equal(t, "0.00000", got.Format(5))
	})
}

func TestSetInsertValueBitIgnoreAdjustment(t *testing.T) {
	proc := testutil.NewProcess(t)
	bit4 := types.New(types.T_bit, 4, 0)
	bit64 := types.New(types.T_bit, 64, 0)

	tests := []struct {
		name    string
		value   *tree.NumVal
		typ     *types.Type
		ignore  bool
		want    uint64
		wantErr bool
	}{
		{
			name:  "boolean converts to one",
			value: tree.NewNumVal(true, "true", false, tree.P_bool),
			typ:   &bit4,
			want:  1,
		},
		{
			name:   "character bytes convert within width",
			value:  tree.NewNumVal("A", "A", false, tree.P_char),
			typ:    &bit4,
			want:   15,
			ignore: true,
		},
		{
			name:  "positive integer converts within width",
			value: tree.NewNumVal(int64(7), "7", false, tree.P_int64),
			typ:   &bit4,
			want:  7,
		},
		{
			name:  "unsigned integer converts within width",
			value: tree.NewNumVal(uint64(8), "8", false, tree.P_uint64),
			typ:   &bit4,
			want:  8,
		},
		{
			name:  "hexadecimal literal converts",
			value: tree.NewNumVal("0x0f", "0x0f", false, tree.P_hexnum),
			typ:   &bit4,
			want:  15,
		},
		{
			name:  "score binary converts",
			value: tree.NewNumVal("1", "1", false, tree.P_ScoreBinary),
			typ:   &bit64,
			want:  49,
		},
		{
			name:  "floating value rounds within width",
			value: tree.NewNumVal(7.6, "7.6", false, tree.P_float64),
			typ:   &bit4,
			want:  8,
		},
		{
			name:    "strict bit literal overflow fails",
			value:   tree.NewNumVal("0b11111", "0b11111", false, tree.P_bit),
			typ:     &bit4,
			wantErr: true,
		},
		{
			name:   "ignore bit literal overflow saturates",
			value:  tree.NewNumVal("0b11111", "0b11111", false, tree.P_bit),
			typ:    &bit4,
			ignore: true,
			want:   15,
		},
		{
			name:   "ignore negative integer becomes zero",
			value:  tree.NewNumVal(int64(-1), "-1", false, tree.P_int64),
			typ:    &bit4,
			ignore: true,
			want:   0,
		},
		{
			name:   "ignore bit64 floating upper boundary saturates",
			value:  tree.NewNumVal(math.Exp2(64), "18446744073709551616", false, tree.P_float64),
			typ:    &bit64,
			ignore: true,
			want:   math.MaxUint64,
		},
		{
			name:   "ignore negative floating value becomes zero",
			value:  tree.NewNumVal(-1.5, "-1.5", false, tree.P_float64),
			typ:    &bit4,
			ignore: true,
			want:   0,
		},
		{
			name:  "false boolean converts to zero",
			value: tree.NewNumVal(false, "false", false, tree.P_bool),
			typ:   &bit4,
			want:  0,
		},
		{
			name:  "character bytes convert without adjustment",
			value: tree.NewNumVal("A", "A", false, tree.P_char),
			typ: func() *types.Type {
				typ := types.New(types.T_bit, 8, 0)
				return &typ
			}(),
			want: 65,
		},
		{
			name:    "long character literal fails",
			value:   tree.NewNumVal("123456789", "123456789", false, tree.P_char),
			typ:     &bit64,
			wantErr: true,
		},
		{
			name:    "strict integer overflow fails",
			value:   tree.NewNumVal(int64(16), "16", false, tree.P_int64),
			typ:     &bit4,
			wantErr: true,
		},
		{
			name:    "strict unsigned overflow fails",
			value:   tree.NewNumVal(uint64(16), "16", false, tree.P_uint64),
			typ:     &bit4,
			wantErr: true,
		},
		{
			name:    "strict hexadecimal overflow fails",
			value:   tree.NewNumVal("0x10", "0x10", false, tree.P_hexnum),
			typ:     &bit4,
			wantErr: true,
		},
		{
			name:    "strict score binary overflow fails",
			value:   tree.NewNumVal("1", "1", false, tree.P_ScoreBinary),
			typ:     &bit4,
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			canInsert, got, err := SetInsertValueBit(proc, tc.value, tc.typ, tc.ignore)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.True(t, canInsert)
			require.Equal(t, tc.want, got)
		})
	}

	require.Equal(t, uint64(0), bitMaxValue(0))
	require.Equal(t, uint64(15), bitMaxValue(4))
	require.Equal(t, uint64(math.MaxUint64), bitMaxValue(64))
	require.True(t, bitFloatOutOfRange(math.Inf(1), 4))
	require.True(t, bitFloatOutOfRange(math.Exp2(64), 64))
	require.False(t, bitFloatOutOfRange(15, 4))
}

func TestScoreBinaryToInt(t *testing.T) {
	var val uint64
	var err error

	val, err = ScoreBinaryToInt("1")
	require.NoError(t, err)
	require.Equal(t, uint64(49), val)

	val, err = ScoreBinaryToInt("1234")
	require.NoError(t, err)
	require.Equal(t, uint64(825373492), val)

	_, err = ScoreBinaryToInt("123456789")
	require.Error(t, err)

	val, err = ScoreBinaryToInt("阿斯")
	require.NoError(t, err)
	require.Equal(t, uint64(256842263860911), val)
}

func TestSetInsertValueTimeStamp_MinValueValidation(t *testing.T) {
	// Test that timestamp minimum value validation works correctly across different timezones
	// MySQL behavior: TIMESTAMP valid range is always UTC [1970-01-01 00:00:01, 2038-01-19 03:14:07]
	// The input local time is converted to UTC using current time_zone, then checked against the range.
	// Timezones further west (smaller UTC offset) allow earlier local dates.

	typ := types.T_timestamp.ToType()
	typ.Scale = 6

	testCases := []struct {
		name        string
		timezone    *time.Location
		input       string
		shouldError bool
		description string
	}{
		{
			name:        "UTC+8_before_min",
			timezone:    time.FixedZone("UTC+8", 8*3600),
			input:       "1969-12-31 23:59:59",
			shouldError: true,
			description: "UTC+8: 1969-12-31 23:59:59 -> UTC 1969-12-31 15:59:59 (before min, should error)",
		},
		{
			name:        "UTC_before_min",
			timezone:    time.UTC,
			input:       "1969-12-31 23:59:59",
			shouldError: true,
			description: "UTC: 1969-12-31 23:59:59 -> UTC 1969-12-31 23:59:59 (before min, should error)",
		},
		{
			name:        "UTC-8_after_min",
			timezone:    time.FixedZone("UTC-8", -8*3600),
			input:       "1969-12-31 23:59:59",
			shouldError: false,
			description: "UTC-8: 1969-12-31 23:59:59 -> UTC 1970-01-01 07:59:59 (after min, should pass)",
		},
		{
			name:        "UTC+8_at_min",
			timezone:    time.FixedZone("UTC+8", 8*3600),
			input:       "1970-01-01 00:00:01",
			shouldError: true,
			description: "UTC+8: 1970-01-01 00:00:01 -> UTC 1969-12-31 16:00:01 (before min, should error)",
		},
		{
			name:        "UTC_at_min",
			timezone:    time.UTC,
			input:       "1970-01-01 00:00:01",
			shouldError: false,
			description: "UTC: 1970-01-01 00:00:01 -> UTC 1970-01-01 00:00:01 (at min, should pass)",
		},
		{
			name:        "zero_timestamp",
			timezone:    time.UTC,
			input:       "0000-00-00 00:00:00",
			shouldError: false,
			description: "the dedicated zero timestamp sentinel bypasses the normal minimum range check",
		},
		{
			name:        "UTC-8_at_min",
			timezone:    time.FixedZone("UTC-8", -8*3600),
			input:       "1969-12-31 16:00:01",
			shouldError: false,
			description: "UTC-8: 1969-12-31 16:00:01 -> UTC 1970-01-01 00:00:01 (at min, should pass)",
		},
		{
			name:        "UTC+8_valid",
			timezone:    time.FixedZone("UTC+8", 8*3600),
			input:       "2024-01-01 12:00:00",
			shouldError: false,
			description: "UTC+8: 2024-01-01 12:00:00 -> UTC 2024-01-01 04:00:00 (valid, should pass)",
		},
		{
			name:        "UTC_valid",
			timezone:    time.UTC,
			input:       "2024-01-01 12:00:00",
			shouldError: false,
			description: "UTC: 2024-01-01 12:00:00 -> UTC 2024-01-01 12:00:00 (valid, should pass)",
		},
		{
			name:        "UTC-8_valid",
			timezone:    time.FixedZone("UTC-8", -8*3600),
			input:       "2024-01-01 12:00:00",
			shouldError: false,
			description: "UTC-8: 2024-01-01 12:00:00 -> UTC 2024-01-01 20:00:00 (valid, should pass)",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			proc.Base.SessionInfo.TimeZone = tc.timezone

			numVal := tree.NewNumVal(tc.input, tc.input, false, tree.P_char)
			canInsert, isnull, res, err := SetInsertValueTimeStamp(proc, numVal, &typ)

			if tc.shouldError {
				require.False(t, canInsert, tc.description)
				require.Error(t, err, tc.description)
			} else {
				require.True(t, canInsert, tc.description)
				require.NoError(t, err, tc.description)
				require.False(t, isnull, tc.description)
				if tc.input == "0000-00-00 00:00:00" {
					require.Equal(t, types.ZeroTimestamp, res, tc.description)
				} else {
					require.GreaterOrEqual(t, res, types.TimestampMinValue, tc.description)
				}
			}
		})
	}
}

func TestSetInsertValueRejectsZeroTemporalInStrictNoZeroDateMode(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.SetResolveVariableFunc(func(name string, isSystemVar, isGlobalVar bool) (interface{}, error) {
		require.Equal(t, "sql_mode", name)
		require.True(t, isSystemVar)
		require.False(t, isGlobalVar)
		return "STRICT_TRANS_TABLES,NO_ZERO_DATE,NO_ZERO_IN_DATE", nil
	})

	dateType := types.T_date.ToType()
	datetimeType := types.T_datetime.ToType()
	timestampType := types.T_timestamp.ToType()
	for _, tc := range []struct {
		name string
		call func() (bool, error)
	}{
		{
			name: "date",
			call: func() (bool, error) {
				canInsert, _, _, err := SetInsertValueDate(proc, tree.NewNumVal("0000-00-00", "0000-00-00", false, tree.P_char), &dateType)
				return canInsert, err
			},
		},
		{
			name: "datetime",
			call: func() (bool, error) {
				canInsert, _, _, err := SetInsertValueDateTime(proc, tree.NewNumVal("0000-00-00 00:00:00", "0000-00-00 00:00:00", false, tree.P_char), &datetimeType)
				return canInsert, err
			},
		},
		{
			name: "timestamp",
			call: func() (bool, error) {
				canInsert, _, _, err := SetInsertValueTimeStamp(proc, tree.NewNumVal("0000-00-00 00:00:00", "0000-00-00 00:00:00", false, tree.P_char), &timestampType)
				return canInsert, err
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			canInsert, err := tc.call()
			require.False(t, canInsert)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrTruncatedWrongValue))
		})
	}
}

func TestRejectZeroTemporalWritePolicy(t *testing.T) {
	proc := testutil.NewProcess(t)
	cases := []struct {
		name    string
		resolve func(string, bool, bool) (any, error)
		ignore  bool
		want    bool
		wantErr string
	}{
		{
			name: "strict no zero date rejects",
			resolve: func(name string, isSystemVar, isGlobalVar bool) (any, error) {
				require.Equal(t, "sql_mode", name)
				require.True(t, isSystemVar)
				require.False(t, isGlobalVar)
				return "STRICT_TRANS_TABLES,NO_ZERO_DATE", nil
			},
			want: true,
		},
		{
			name: "traditional rejects",
			resolve: func(string, bool, bool) (any, error) {
				return "TRADITIONAL", nil
			},
			want: true,
		},
		{
			name: "ignore disables rejection",
			resolve: func(string, bool, bool) (any, error) {
				return "STRICT_ALL_TABLES,NO_ZERO_DATE", nil
			},
			ignore: true,
			want:   false,
		},
		{
			name: "non strict does not reject",
			resolve: func(string, bool, bool) (any, error) {
				return "NO_ZERO_DATE", nil
			},
			want: false,
		},
		{
			name:    "nil resolver is conservative false",
			resolve: nil,
			want:    false,
		},
		{
			name: "non string mode is conservative false",
			resolve: func(string, bool, bool) (any, error) {
				return 1, nil
			},
			want: false,
		},
		{
			name: "resolver error is returned",
			resolve: func(string, bool, bool) (any, error) {
				return nil, errors.New("boom")
			},
			wantErr: "boom",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			proc.SetResolveVariableFunc(tc.resolve)
			proc.SetStmtProfile(&process.StmtProfile{})
			proc.GetStmtProfile().SetStatementRuntimeProfile("Insert", "DML", tc.ignore)

			got, err := RejectZeroTemporalWritePolicy(proc)
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}
